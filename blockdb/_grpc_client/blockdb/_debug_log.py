"""Debug 模式表写入日志。dispatcher 在 is_debug() 时调用本模块。

日志通道：env `TABLE_WRITE_FIFO_PATH` 指向的 FIFO 文件（由外部系统创建）。
本模块只负责写；不创建、不读、不清理。

每次写入一条 JSON 行（结尾 `\\n`）：
    {"table_id":"tbl_abc","operation":"upsert_rows","rows_count":N,"rows_sample":[<前 10 条>]}

operation ∈ {upsert_rows, batch_upsert_rows, upsert_block, upsert_block_bundle,
batch_upsert_block_bundle, upsert_time_rows, delete_rows}。

行为约定：
- 首次写入前校验 TABLE_WRITE_FIFO_PATH：未设置 / 路径不存在 / 不是 FIFO → RuntimeError。
- FIFO 用 O_NONBLOCK | O_WRONLY 打开。无 reader 时 open 返回 ENXIO，跳过本次写、不抛；
  下次写再试。运行时 EPIPE（reader 中途断）同样跳过、丢弃 fd 等下次重开。
  目标：SDK 调用绝不因为没人 tail 而 hang 或炸。
- threading.Lock 保护 fd / 单次 os.write 调用。POSIX 在 ≤ PIPE_BUF (4096B) 时单次
  write 原子；本进程多线程靠 Lock 串行。跨进程 + 超长行仍可能穿插。
"""

import datetime as _dt
import errno
import json
import os
import stat
import threading

_ENV_FIFO_PATH = "TABLE_WRITE_FIFO_PATH"
_PREVIEW_LIMIT = 10  # rows_sample 字段只放前 10 项

_lock = threading.Lock()
_fd = None  # 缓存的 FIFO 写 fd；None 表示未打开或上次写失败需重开


def _json_default(o):
    if isinstance(o, _dt.datetime):
        # 与全仓时间戳口径一致：datetime → RFC3339 字符串（naive 当 UTC，'+00:00'→'Z'）。
        if o.tzinfo is None:
            o = o.replace(tzinfo=_dt.timezone.utc)
        s = o.isoformat()
        return s[:-6] + "Z" if s.endswith("+00:00") else s
    if isinstance(o, (bytes, bytearray)):
        return "0x" + o.hex()
    return str(o)


def _fifo_path() -> str:
    path = os.environ.get(_ENV_FIFO_PATH, "")
    if not path:
        raise RuntimeError(
            f"debug 模式开启但未设置环境变量 {_ENV_FIFO_PATH}"
        )
    if not os.path.exists(path):
        raise RuntimeError(
            f"{_ENV_FIFO_PATH}={path} 指向的路径不存在；FIFO 应由外部系统创建"
        )
    mode = os.stat(path).st_mode
    if not stat.S_ISFIFO(mode):
        raise RuntimeError(
            f"{_ENV_FIFO_PATH}={path} 不是 FIFO（mkfifo 创建的命名管道）"
        )
    return path


def _try_open():
    """非阻塞打开 FIFO 写端。无 reader (ENXIO) 时返回 None。其它 OSError 抛出。"""
    path = _fifo_path()
    try:
        return os.open(path, os.O_WRONLY | os.O_NONBLOCK)
    except OSError as e:
        if e.errno == errno.ENXIO:
            return None
        raise


def _emit(operation: str, payload: dict) -> str:
    """序列化 payload 为一行 JSON 写到 FIFO。返回占位 job_id 保持 dispatcher 契约。

    operation 字段永远排在 JSON 第一位，便于 tail 时一眼区分操作类型。
    """
    line = json.dumps(
        {"operation": operation, **payload},
        ensure_ascii=False, default=_json_default,
    ) + "\n"
    data = line.encode("utf-8")

    global _fd
    with _lock:
        if _fd is None:
            _fd = _try_open()
            if _fd is None:
                return "debug-job"  # 无 reader：丢弃本次
        try:
            os.write(_fd, data)
        except OSError as e:
            if e.errno in (errno.EPIPE, errno.EBADF):
                try:
                    os.close(_fd)
                except OSError:
                    pass
                _fd = None
            else:
                raise
    return "debug-job"


def log_upsert_rows(table_id, rows):
    rows = list(rows or [])
    return _emit("upsert_rows", {
        "table_id": table_id,
        "rows_count": len(rows),
        "rows_sample": rows[:_PREVIEW_LIMIT],
    })


def log_delete_rows(table_id, row_ids):
    ids = list(row_ids or [])
    return _emit("delete_rows", {
        "table_id": table_id,
        "rows_count": len(ids),
        "rows_sample": ids[:_PREVIEW_LIMIT],
    })


def log_upsert_block(table_id, rows):
    rows = list(rows or [])
    return _emit("upsert_block", {
        "table_id": table_id,
        "rows_count": len(rows),
        "rows_sample": rows[:_PREVIEW_LIMIT],
    })


def log_upsert_block_bundle(table_id, bundle, rows):
    rows = list(rows or [])
    return _emit("upsert_block_bundle", {
        "table_id": table_id,
        "bundle": bundle,
        "rows_count": len(rows),
        "rows_sample": rows[:_PREVIEW_LIMIT],
    })


def log_batch_upsert_block_bundle(table_id, bundle, rows):
    rows = list(rows or [])
    return _emit("batch_upsert_block_bundle", {
        "table_id": table_id,
        "bundle": bundle,
        "rows_count": len(rows),
        "rows_sample": rows[:_PREVIEW_LIMIT],
    })


def log_batch_upsert_rows(table_id, rows):
    rows = list(rows or [])
    return _emit("batch_upsert_rows", {
        "table_id": table_id,
        "rows_count": len(rows),
        "rows_sample": rows[:_PREVIEW_LIMIT],
    })


def log_upsert_time_rows(table_id, rows):
    rows = list(rows or [])
    return _emit("upsert_time_rows", {
        "table_id": table_id,
        "rows_count": len(rows),
        "rows_sample": rows[:_PREVIEW_LIMIT],
    })


def _reset_for_test():
    """测试用：关闭 fd、清状态。生产代码不要调。"""
    global _fd
    with _lock:
        if _fd is not None:
            try:
                os.close(_fd)
            except OSError:
                pass
            _fd = None
