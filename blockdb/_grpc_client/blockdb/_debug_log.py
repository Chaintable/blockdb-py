"""Table write logging in debug mode. The dispatcher calls this module when is_debug() is true.

Log channel: the FIFO file named by the env var `TABLE_WRITE_FIFO_PATH` (created by an external
system). This module only writes; it never creates, reads or cleans up.

Each write is one JSON line (ending in `\\n`):
    {"table_id":"tbl_abc","operation":"upsert_rows","rows_count":N,"rows_sample":[<first 10>]}

operation is one of {upsert_rows, batch_upsert_rows, upsert_block, upsert_block_bundle,
batch_upsert_block_bundle, upsert_time_rows, delete_rows}.

Behaviour:
- TABLE_WRITE_FIFO_PATH is validated before the first write: unset / missing path / not a FIFO -> RuntimeError.
- The FIFO is opened with O_NONBLOCK | O_WRONLY. With no reader, open returns ENXIO and the write
  is skipped rather than raised, to be retried next time. An EPIPE at runtime (the reader went
  away) is skipped the same way, discarding the fd so it is reopened next time. The goal: an SDK
  call must never hang or blow up just because nobody is tailing the FIFO.
- A threading.Lock protects the fd and each single os.write call. POSIX makes a single write
  atomic up to PIPE_BUF (4096B); threads in this process are serialised by the Lock. Across
  processes, and for very long lines, interleaving is still possible.
"""

import datetime as _dt
import errno
import json
import os
import stat
import threading

_ENV_FIFO_PATH = "TABLE_WRITE_FIFO_PATH"
_PREVIEW_LIMIT = 10  # rows_sample only carries the first 10 items

_lock = threading.Lock()
_fd = None  # cached FIFO write fd; None means not open, or the last write failed and it needs reopening


def _json_default(o):
    if isinstance(o, _dt.datetime):
        # Same timestamp convention as the rest of the repo: datetime -> RFC3339 string (naive is
        # UTC, '+00:00' -> 'Z').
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
            f"debug mode is on but the env var {_ENV_FIFO_PATH} is not set"
        )
    if not os.path.exists(path):
        raise RuntimeError(
            f"the path {_ENV_FIFO_PATH}={path} points at does not exist; the FIFO should be created by an external system"
        )
    mode = os.stat(path).st_mode
    if not stat.S_ISFIFO(mode):
        raise RuntimeError(
            f"{_ENV_FIFO_PATH}={path} is not a FIFO (a named pipe created with mkfifo)"
        )
    return path


def _try_open():
    """Open the FIFO's write end non-blockingly. Returns None when there is no reader (ENXIO); any
    other OSError is raised."""
    path = _fifo_path()
    try:
        return os.open(path, os.O_WRONLY | os.O_NONBLOCK)
    except OSError as e:
        if e.errno == errno.ENXIO:
            return None
        raise


def _emit(operation: str, payload: dict) -> str:
    """Serialise payload into one JSON line and write it to the FIFO. Returns a placeholder job_id
    to keep the dispatcher's contract.

    The operation field always comes first in the JSON, so tailing makes the operation type obvious.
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
                return "debug-job"  # no reader: drop this one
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


def log_batch_upsert_time_rows(table_id, rows):
    rows = list(rows or [])
    return _emit("batch_upsert_time_rows", {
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
    """For tests: close the fd and clear the state. Not for production code."""
    global _fd
    with _lock:
        if _fd is not None:
            try:
                os.close(_fd)
            except OSError:
                pass
            _fd = None
