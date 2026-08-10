"""Mock 实现：in-memory dict，同时覆盖 L1 + L2 table 操作.

一进程一份全局存储，供 Phase 2-5 离线开发使用。
- L1: storage[table_id][row_id_str] = row_dict
- L2: 把 block_id 当作 row_id_str，写入同一字典结构（Phase 3 再细分 state / event）
"""

import re
from dataclasses import dataclass

_store: dict = {}   # table_id -> dict[row_id_str, row_dict]
_job_seq = 0


def reset():
    """测试用：清空全局存储。"""
    global _job_seq, _store
    _store = {}
    _job_seq = 0


def _bucket(table_id: str) -> dict:
    return _store.setdefault(table_id, {})


def _next_job_id() -> str:
    global _job_seq
    _job_seq += 1
    return f"mock-job-{_job_seq}"


def _k(row_id) -> str:
    return str(row_id)


# ---------- L1 read ----------

def get_row(table_id: str, row_id) -> dict:
    return _bucket(table_id).get(_k(row_id))


def batch_get_rows(table_id: str, row_ids) -> list:
    bucket = _bucket(table_id)
    return [bucket.get(_k(r)) for r in row_ids if _k(r) in bucket]


def filter_rows(table_id: str, filters: str = "", order_by: str = "",
                limit: int = 0, offset: int = 0) -> list:
    rows = list(_bucket(table_id).values())
    if offset:
        rows = rows[offset:]
    if limit:
        rows = rows[:limit]
    return rows


def _table_id_from_sql(sql: str) -> str:
    """mock 实现：从 SQL 里抠 table_id（仅支持 `FROM \`name\`` 这种最常见形式）."""
    m = re.search(r"FROM\s+`([^`]+)`", sql, re.IGNORECASE)
    if m:
        return m.group(1)
    m = re.search(r"FROM\s+(\S+)", sql, re.IGNORECASE)
    return m.group(1) if m else ""


def scan_iter(sql: str):
    table_id = _table_id_from_sql(sql)
    for row in _bucket(table_id).values():
        yield row


def scan(sql: str) -> list:
    return list(scan_iter(sql))


# ---------- L1 write ----------

def upsert_rows(table_id: str, rows: list, sync: bool = False, condition=None) -> str:
    # mock 不实现条件 upsert 语义，condition 仅为与真实实现保持签名一致而接收。
    bucket = _bucket(table_id)
    for row in rows:
        key = None
        if isinstance(row, dict):
            for k in ("row_id", "id", "block_id"):
                if k in row:
                    key = _k(row[k])
                    break
        if key is None:
            key = _k(len(bucket))
        existing = bucket.get(key, {})
        if isinstance(row, dict):
            existing.update(row)
        bucket[key] = existing
    return _next_job_id()


def delete_rows(table_id: str, row_ids, sync: bool = False) -> str:
    bucket = _bucket(table_id)
    for r in row_ids:
        bucket.pop(_k(r), None)
    return _next_job_id()


# ---------- L2 read ----------

def get_event(table_id: str, event_id, current_block=None) -> dict:
    return _bucket(table_id).get(_k(event_id))


def get_state(table_id: str, state_id, current_block=None) -> dict:
    return _bucket(table_id).get(_k(state_id))


def get_block_rows(table_id: str, block) -> list:
    block_id = block.id if hasattr(block, "id") else str(block)
    bucket = _bucket(table_id)
    return [r for r in bucket.values() if r.get("block_id") == block_id]


# ---------- L2 write ----------

def upsert_block(table_id: str, block, rows: list, sync: bool = False) -> str:
    block_id = block.id if hasattr(block, "id") else str(block)
    height = block.height if hasattr(block, "height") else None
    timestamp = block.timestamp if hasattr(block, "timestamp") else None
    bucket = _bucket(table_id)
    for row in rows:
        if isinstance(row, dict):
            row = {**row, "block_id": block_id, "block_height": height,
                   "block_timestamp": timestamp}
            key = _k(row.get("row_id") or row.get("id") or len(bucket))
            bucket[key] = row
    return _next_job_id()


def upsert_block_bundle(table_id: str, bundle: int, rows: list, sync: bool = False) -> str:
    bucket = _bucket(table_id)
    for row in rows:
        if isinstance(row, dict):
            row = {**row, "bundle": bundle}
            key = _k(row.get("row_id") or row.get("id") or len(bucket))
            bucket[key] = row
    return _next_job_id()


# ---------- L2 batch write ----------

def batch_upsert_block_bundle(table_id: str, bundle: int, rows) -> str:
    """mock 不区分 S3 批量写和普通 bundle 写，落同一份内存存储。"""
    return upsert_block_bundle(table_id, bundle, list(rows))


def batch_upsert_rows(table_id: str, rows, condition=None, update_columns=None) -> str:
    """同上：mock 里 L1 的 S3 批量写就是普通 upsert。"""
    return upsert_rows(table_id, list(rows), condition=condition)


def cancel_write_job(table_id: str, job_id: str) -> str:
    """mock 的 job 是同步落库的，没有可取消的中间态；原样返回保持签名。"""
    return job_id
