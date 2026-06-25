"""Real 实现：blockDB Table RPC 封装.

依赖 pb2：common / table / block / time。Value wrap 走 _serde；ResultSet → list[dict] 同样走 _serde。
Phase 4 会把 LogicalType 接入 ResultSet 反序列化（目前按 Value oneof 朴素还原）。

dev 环境为「合并前」按 service 拆分部署（见 connection.py 与
docs/修改endpoint/blockdb dev环境部署.md），故 stub 仍是 TableReadService 等
per-layer，按 kind 拨对应 channel。
"""

import blockdb._grpc_client as grpc_client  # noqa: F401  # 注入 pb2 path

import common_pb2  # noqa: E402
import table_pb2  # noqa: E402
import table_pb2_grpc  # noqa: E402
import block_pb2  # noqa: E402
import block_pb2_grpc  # noqa: E402
import time_pb2  # noqa: E402
import time_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client.blockdb import _serde  # noqa: E402


# ---------- Table Read ----------

def get_row(table_id: str, row_id) -> dict:
    stub = table_pb2_grpc.TableReadServiceStub(connection.table_read_channel())
    req = table_pb2.GetRowRequest(table_id=table_id, row_id=_serde.py_to_value(row_id))
    resp = stub.GetRow(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


def batch_get_rows(table_id: str, row_ids) -> list:
    stub = table_pb2_grpc.TableReadServiceStub(connection.table_read_channel())
    req = table_pb2.BatchGetRowsRequest(
        table_id=table_id,
        row_ids=[_serde.py_to_value(r) for r in row_ids],
    )
    resp = stub.BatchGetRows(req)
    return _serde.resultset_to_rows(resp.result)


def filter_rows(table_id: str, filters: str = "", order_by: str = "",
                limit: int = 0, offset: int = 0) -> list:
    stub = table_pb2_grpc.TableReadServiceStub(connection.table_read_channel())
    req = table_pb2.FilterRowsRequest(
        table_id=table_id, filters=filters, order_by=order_by,
        limit=limit, offset=offset,
    )
    resp = stub.FilterRows(req)
    return _serde.resultset_to_rows(resp.result)


def scan_iter(sql: str):
    """Server-streaming Scan: 一行一行 yield，避免大表一次性吃光内存。

    服务端 proto: `message ScanRequest { string sql = 1; }`。整段 SQL 由调用方
    自己拼，wrapper 透传。
    """
    stub = table_pb2_grpc.TableScanServiceStub(connection.table_scan_channel())
    req = table_pb2.ScanRequest(sql=sql)
    for resp in stub.Scan(req):
        for row in _serde.resultset_to_rows(resp.result):
            yield row


def scan(sql: str) -> list:
    """Buffered scan：一次性吃完 stream，回 list[dict]。大表请用 scan_iter。"""
    return list(scan_iter(sql))


# ---------- Table Write ----------

def upsert_rows(table_id: str, rows: list, sync: bool = False, condition=None) -> str:
    """condition=(column, "if_smaller"|"if_larger") 时走服务端条件 upsert。"""
    stub = table_pb2_grpc.TableWriteServiceStub(connection.table_write_channel())
    req = table_pb2.UpsertRowsRequest(
        table_id=table_id,
        rows=_serde.rows_to_writerows(rows),
        condition=_serde.build_upsert_condition(condition),
        sync=sync,
    )
    resp = stub.UpsertRows(req)
    return resp.result.job_id


def delete_rows(table_id: str, row_ids, sync: bool = False) -> str:
    stub = table_pb2_grpc.TableWriteServiceStub(connection.table_write_channel())
    req = table_pb2.DeleteRowsRequest(
        table_id=table_id,
        row_ids=[_serde.py_to_value(r) for r in row_ids],
        sync=sync,
    )
    resp = stub.DeleteRows(req)
    return resp.result.job_id


# ---------- Block Read ----------

def _block_pb(block) -> "common_pb2.Block":
    pb = common_pb2.Block()
    if block is None:
        return pb
    pb.block_id = getattr(block, "id", "") or ""
    pb.height = getattr(block, "height", 0) or 0
    pb.timestamp = getattr(block, "timestamp", 0) or 0
    return pb


def get_event(table_id: str, event_id, current_block=None) -> dict:
    stub = block_pb2_grpc.BlockReadServiceStub(connection.block_read_channel())
    req = block_pb2.GetEventRequest(
        table_id=table_id,
        event_id=_serde.py_to_value(event_id),
        current_block=_block_pb(current_block),
    )
    resp = stub.GetEvent(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


def get_state(table_id: str, state_id, current_block=None) -> dict:
    stub = block_pb2_grpc.BlockReadServiceStub(connection.block_read_channel())
    req = block_pb2.GetStateRequest(
        table_id=table_id,
        state_id=_serde.py_to_value(state_id),
        current_block=_block_pb(current_block),
    )
    resp = stub.GetState(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


# ---------- L2 BlockRead ----------

def get_block_rows(table_id: str, block) -> list:
    stub = block_pb2_grpc.L2BlockReadServiceStub(connection.block_blockread_channel())
    req = block_pb2.GetBlockRowsRequest(table_id=table_id, block=_block_pb(block))
    resp = stub.GetBlockRows(req)
    return _serde.resultset_to_rows(resp.result)


# ---------- Block Write ----------

def upsert_block(table_id: str, block, rows: list, sync: bool = False, condition=None) -> str:
    """condition=(column, "if_smaller"|"if_larger") 时走服务端条件 upsert。"""
    stub = block_pb2_grpc.BlockWriteServiceStub(connection.block_write_channel())
    req = block_pb2.UpsertBlockRequest(
        table_id=table_id,
        block=_block_pb(block),
        rows=_serde.rows_to_writerows(rows),
        condition=_serde.build_upsert_condition(condition),
        sync=sync,
    )
    resp = stub.UpsertBlock(req)
    return resp.result.job_id


def upsert_block_bundle(table_id: str, bundle: int, rows: list, sync: bool = False,
                        condition=None) -> str:
    """按 bundle（int64 高度区间标识）批量 upsert 多行，不携带单个 Block 元信息。

    condition=(column, "if_smaller"|"if_larger") 时走服务端条件 upsert。
    """
    stub = block_pb2_grpc.BlockWriteServiceStub(connection.block_write_channel())
    req = block_pb2.UpsertBlockBundleRequest(
        table_id=table_id,
        bundle=bundle,
        rows=_serde.rows_to_writerows(rows),
        condition=_serde.build_upsert_condition(condition),
        sync=sync,
    )
    resp = stub.UpsertBlockBundle(req)
    return resp.result.job_id


# ---------- Time Read ----------

def get_value(table_id: str, row_id: str, time_at: str) -> dict:
    """查询某对象在某时间桶时的状态。row_id / time_at 按 proto 是裸 string。"""
    stub = time_pb2_grpc.TimeReadServiceStub(connection.time_read_channel())
    req = time_pb2.GetValueRequest(table_id=table_id, row_id=row_id, time_at=time_at)
    resp = stub.GetValue(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


# ---------- Time Write ----------

def upsert_time_rows(table_id: str, time_at: str, rows: list, sync: bool = False) -> str:
    """往某个时间桶内批量 upsert 多行。行内若带 time_at 由服务端忽略。"""
    stub = time_pb2_grpc.TimeWriteServiceStub(connection.time_write_channel())
    req = time_pb2.UpsertTimeRowsRequest(
        table_id=table_id,
        time_at=time_at,
        rows=_serde.rows_to_writerows(rows),
        sync=sync,
    )
    resp = stub.UpsertTimeRows(req)
    return resp.result.job_id
