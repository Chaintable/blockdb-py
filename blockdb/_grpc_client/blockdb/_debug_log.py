"""Debug 模式日志格式化。dispatcher 在 is_debug() 时调用本模块。

输出形如：
    [DEBUG][BLOCKDB_UPSERT_ROW] {"table_id":"...","rows_count":N,"data":[前 10 项]}

`[DEBUG]` 前缀供未来日志系统识别 stdout 里的调试输出。
"""

import datetime as _dt
import json

_PREVIEW_LIMIT = 10  # data 字段只放前 10 项，避免大批量写时刷屏


def _json_default(o):
    if isinstance(o, _dt.datetime):
        return int(o.timestamp())
    if isinstance(o, (bytes, bytearray)):
        return "0x" + o.hex()
    return str(o)


def _emit(tag: str, payload: dict) -> str:
    line = json.dumps(payload, ensure_ascii=False, default=_json_default)
    print(f"[DEBUG][{tag}] {line}", flush=True)
    return "debug-job"  # 占位 job_id，保持 dispatcher 写函数的返回契约


def log_upsert_rows(table_id, rows):
    rows = list(rows or [])
    return _emit("BLOCKDB_UPSERT_ROW", {
        "table_id": table_id,
        "rows_count": len(rows),
        "data": rows[:_PREVIEW_LIMIT],
    })


def log_delete_rows(table_id, row_ids):
    ids = list(row_ids or [])
    return _emit("BLOCKDB_DELETE_ROW", {
        "table_id": table_id,
        "rows_count": len(ids),
        "data": ids[:_PREVIEW_LIMIT],
    })


def log_upsert_block(table_id, rows):
    rows = list(rows or [])
    return _emit("BLOCKDB_UPSERT_BLOCK", {
        "table_id": table_id,
        "rows_count": len(rows),
        "data": rows[:_PREVIEW_LIMIT],
    })


def log_upsert_time_rows(table_id, rows):
    rows = list(rows or [])
    return _emit("BLOCKDB_UPSERT_TIME_ROWS", {
        "table_id": table_id,
        "rows_count": len(rows),
        "data": rows[:_PREVIEW_LIMIT],
    })
