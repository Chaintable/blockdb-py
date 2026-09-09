"""Mock implementation: an in-memory dict covering both L1 and L2 table operations.

One global store per process, for offline development in Phases 2-5.
- L1: storage[table_id][row_id_str] = row_dict
- L2: block_id is used as row_id_str, written into the same dict structure (state / event are
      split apart in Phase 3)
"""

import re
from dataclasses import dataclass

_store: dict = {}   # table_id -> dict[row_id_str, row_dict]
_job_seq = 0


def reset():
    """For tests: clear the global store."""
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
    return [bucket.get(_k(r)) for r in row_ids]


def filter_rows(table_id: str, filters: str = "", order_by: str = "",
                limit: int = 0, offset: int = 0) -> list:
    rows = list(_bucket(table_id).values())
    if offset:
        rows = rows[offset:]
    if limit:
        rows = rows[:limit]
    return rows


def _table_id_from_sql(sql: str) -> str:
    """Mock implementation: pull the table_id out of the SQL (only the most common ``FROM `name` `` form)."""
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

def upsert_rows(table_id: str, rows: list, condition=None) -> str:
    # The mock does not implement conditional upsert semantics; condition is accepted only to keep
    # the signature identical to the real implementation.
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


def delete_rows(table_id: str, row_ids) -> str:
    bucket = _bucket(table_id)
    for r in row_ids:
        bucket.pop(_k(r), None)
    return _next_job_id()


# ---------- L2 read ----------

def get_event(table_id: str, event_id, current_block=None) -> dict:
    return _bucket(table_id).get(_k(event_id))


def get_state(table_id: str, state_id, current_block=None) -> dict:
    return _bucket(table_id).get(_k(state_id))


def batch_get_events(table_id: str, event_ids, current_block=None) -> list:
    bucket = _bucket(table_id)
    return [bucket.get(_k(e)) for e in event_ids]


def batch_get_states(table_id: str, state_ids, current_block=None) -> list:
    bucket = _bucket(table_id)
    return [bucket.get(_k(s)) for s in state_ids]


def get_consensus_height(table_id: str) -> int:
    """The mock keeps no `_height` range bookkeeping: it reports the highest block_height written to
    the table, and 0 when nothing was (the server's "no consensus yet" answer)."""
    heights = [r.get("block_height") for r in _bucket(table_id).values()
               if isinstance(r, dict) and r.get("block_height") is not None]
    return max((int(h) for h in heights), default=0)


def get_block_rows(table_id: str, block) -> list:
    block_id = block.id if hasattr(block, "id") else str(block)
    bucket = _bucket(table_id)
    return [r for r in bucket.values() if r.get("block_id") == block_id]


# ---------- L2 write ----------

def upsert_block(table_id: str, block, rows: list) -> str:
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


# ---------- L2 batch write ----------

def batch_upsert_block_bundle(table_id: str, bundle: int, rows) -> str:
    """The mock skips the S3 round trip: the rows land straight in the same in-memory store."""
    bucket = _bucket(table_id)
    for row in rows:
        if isinstance(row, dict):
            row = {**row, "bundle": bundle}
            key = _k(row.get("row_id") or row.get("id") or len(bucket))
            bucket[key] = row
    return _next_job_id()


def batch_upsert_rows(table_id: str, rows, condition=None) -> str:
    """Likewise: in the mock, an L1 S3 bulk write is just a plain upsert."""
    return upsert_rows(table_id, list(rows), condition=condition)


def batch_upsert_time_rows(table_id: str, rows) -> str:
    """The mock keeps the points as they were handed over, keyed by id+time_at: none of the
    server's bucket alignment, dedup or compaction is reproduced here."""
    bucket = _bucket(table_id)
    for row in rows:
        if isinstance(row, dict):
            bucket[_k(f"{row.get('id')}@{row.get('time_at')}")] = dict(row)
    return _next_job_id()


def cancel_write_job(table_id: str, job_id: str) -> str:
    """The mock's jobs are written synchronously, so there is no intermediate state to cancel; the id is returned unchanged to keep the signature."""
    return job_id
