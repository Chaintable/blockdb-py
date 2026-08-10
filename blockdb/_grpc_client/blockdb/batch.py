"""Real 实现：blockDB BatchWriteService（大批量写：presigned URL 传 S3 + 提交 job）。

三步流程（服务端 docs/block-db-design/batch-write-service-design.md）：
  1. InitWriteJob      → 拿 job_id 和 S3 presigned PUT url（有效期 1h）
  2. HTTP PUT 上传对象 → 多条 WriteRow 用 protodelim（varint 长度前缀 + 消息体）串成
                        一个不压缩的对象，**直连 S3，不走 proxy 的 UDS**
  3. CommitWriteJob    → 通知服务端；导入是异步的，客户端不用等结果，也拿不到结果

与 upsert_block_bundle 的区别：那条路是行数据经 gRPC 进服务端，受 proxy/gRPC 消息大小
限制；这条路数据走 S3，gRPC 上只过元信息，适合一次写很多行。

服务端限制（现阶段）：目标表必须已有配套的 `<table>._write` job 表（建表时一起建），
否则 InitWriteJob 报 NOT_FOUND。

行格式要求（2026-08-10 实测，不满足则 job 变 failed，且 `_write` 表里不记原因）：
- 每行自带 `block_height` + `block_id` + `block_timestamp`，服务端不按高度自动补；
- HASH / TXID 这类列要合法的 32 位 hex（服务端二进制存储，校验 got/want 长度）。
"""

import urllib.error
import urllib.request

import blockdb._grpc_client as grpc_client  # noqa: F401  # 注入 pb2 path

import common_pb2  # noqa: E402
import batch_pb2  # noqa: E402
import batch_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client.blockdb import _serde  # noqa: E402

# 单次 PUT 的上传超时（秒）。上传是一次性把整个对象发出去，大批量时给足时间。
_UPLOAD_TIMEOUT = 600

# S3 单次 PutObject 上限 5 GiB；超了要走 multipart，本 SDK 不做，直接报错。
_MAX_OBJECT_BYTES = 5 * 1024 * 1024 * 1024


def _stub():
    return connection.get_stub("batch_write", batch_pb2_grpc.BatchWriteServiceStub)


def _varint(n: int) -> bytes:
    """base-128 varint 编码，与 Go protodelim 的长度前缀同一口径。"""
    out = bytearray()
    while n > 0x7F:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def encode_rows(rows):
    """list[dict]（或任意可迭代）→ (protodelim 字节串, 行数)。

    单个 WriteRow 反复 Clear() 复用，避免每行新建一个 message；rows 可以是
    generator，只遍历一次。
    """
    buf = bytearray()
    count = 0
    row_pb = common_pb2.WriteRow()
    for row in rows:
        row_pb.Clear()
        for key, value in row.items():
            row_pb.fields[key].CopyFrom(_serde.py_to_value(value))
        payload = row_pb.SerializeToString()
        buf += _varint(len(payload))
        buf += payload
        count += 1
    if len(buf) > _MAX_OBJECT_BYTES:
        raise ValueError(
            f"batch write 对象 {len(buf)} 字节，超过单次上传上限 "
            f"{_MAX_OBJECT_BYTES} 字节；请把 rows 拆成多个 job"
        )
    return bytes(buf), count


def upload(data_url: str, payload: bytes) -> None:
    """把序列化好的对象 PUT 到 presigned url。

    presigned url 只签了 host，附加请求头不影响签名。失败直接抛：job 留在 prepared，
    4h 后服务端自己 expire，重试就是重新走一遍 init。
    """
    req = urllib.request.Request(
        data_url,
        data=payload,
        method="PUT",
        headers={"Content-Type": "application/octet-stream"},
    )
    try:
        with urllib.request.urlopen(req, timeout=_UPLOAD_TIMEOUT) as resp:
            status = resp.status
    except urllib.error.HTTPError as e:  # S3 的报错正文是 XML，带上便于定位
        body = e.read(4096).decode("utf-8", "replace")
        raise RuntimeError(f"batch write 上传失败：HTTP {e.code} {body}") from e
    except urllib.error.URLError as e:
        raise RuntimeError(f"batch write 上传失败：{e.reason}") from e
    if not 200 <= status < 300:
        raise RuntimeError(f"batch write 上传失败：HTTP {status}")


# ---------- 三个 RPC ----------

def init_write_job(table_id: str, bundle=None, condition=None, update_columns=None):
    """建 job，返回 (job_id, data_url)。

    bundle 非 None 走 block 表覆盖写策略（block_overwrite）；否则走普通表 upsert
    策略（normal_upsert，condition 同 upsert_rows 的 (列名, 'if_smaller'|'if_larger')，
    update_columns 见 batch_upsert_rows）。
    """
    req = batch_pb2.InitWriteJobRequest(table_id=table_id)
    if bundle is not None:
        req.block_overwrite.block_bundle = bundle
    else:
        req.normal_upsert.SetInParent()  # 没 condition / update_columns 也要把 oneof 选中
        cond = _serde.build_upsert_condition(condition)
        if cond is not None:
            req.normal_upsert.condition.CopyFrom(cond)
        if update_columns:
            req.normal_upsert.update_columns.extend(update_columns)
    resp = _stub().InitWriteJob(req)
    return resp.job_id, resp.data_url


def commit_write_job(table_id: str, job_id: str, row_count: int) -> str:
    """告诉服务端对象传完了。服务端 headObject 校验对象存在后转 submitted。"""
    req = batch_pb2.CommitWriteJobRequest(
        table_id=table_id,
        job_id=job_id,
        file=batch_pb2.FileInfo(row_count=row_count),
    )
    return _stub().CommitWriteJob(req).job_id


def cancel_write_job(table_id: str, job_id: str) -> str:
    """幂等取消：只对 submitted 的 job 有效；已终态（succeed/failed/cancelled/
    expired）返回成功，prepared 会报错（还没提交，等它自己过期即可）。"""
    req = batch_pb2.CancelWriteJobRequest(table_id=table_id, job_id=job_id)
    return _stub().CancelWriteJob(req).job_id


# ---------- 编排 ----------

def batch_upsert_block_bundle(table_id: str, bundle: int, rows) -> str:
    """init → 上传 → commit 一条龙，返回 job_id。

    先序列化再 init：行数据有问题时不会在服务端留下一个空转的 prepared job。
    """
    payload, row_count = encode_rows(rows)
    job_id, data_url = init_write_job(table_id, bundle=bundle)
    upload(data_url, payload)
    return commit_write_job(table_id, job_id, row_count)


def batch_upsert_rows(table_id: str, rows, condition=None, update_columns=None) -> str:
    """普通表（L1）的大批量 upsert，同样是 init → 上传 → commit，返回 job_id。

    update_columns 留空时服务端按第一行推断要更新的非 id 列；给了就只更新这些列，
    此时 rows 里也不能出现这些列之外的列（多带一列 job 会 failed）。condition 的列
    必须在 update_columns 里（这条是 InitWriteJob 就校验，直接报 InvalidArgument）。
    """
    payload, row_count = encode_rows(rows)
    job_id, data_url = init_write_job(
        table_id, condition=condition, update_columns=update_columns)
    upload(data_url, payload)
    return commit_write_job(table_id, job_id, row_count)
