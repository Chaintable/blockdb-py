"""Real implementation: blockDB BatchWriteService (bulk writes: presigned URL to S3 + job
submission).

Three steps (server-side docs/block-db-design/batch-write-service-design.md):
  1. InitWriteJob      -> returns a job_id and an S3 presigned PUT url (valid for 1h)
  2. HTTP PUT upload   -> many WriteRow messages are strung into one uncompressed object with
                          protodelim (varint length prefix + message body), sent **straight to S3,
                          not through the proxy's UDS**
  3. CommitWriteJob    -> tell the server; the import is asynchronous, so the client neither waits
                          for nor receives its result

This is the only way to write a whole bundle at once: the gRPC UpsertBlockBundle rpc it replaced
(row data inside the request, bounded by proxy/gRPC message size limits) has been retired
server-side.

Server-side restriction (for now): the target table must already have a companion `<table>._write`
job table (created together with the table), otherwise InitWriteJob answers NOT_FOUND.

Block table row format requirements (measured 2026-08-10; violating them makes the job fail without
recording a reason in the `_write` table):
- every row carries `block_height` + `block_id` + `block_timestamp`; the server does not fill them
  in by height;
- HASH / TXID columns need valid 32-character hex (the server stores them as binary and checks the
  got/want length).

Time table row format requirements: exactly the three fixed columns `id` + `time_at` + `value`, all
non-null, with `time_at` a string. They are checked here in _time_rows rather than left to the
server, because a time table's `_write` has no error_message column at all: a rejected row turns
the whole job into a bare `failed` with no reason anywhere.
"""

import urllib.error
import urllib.request

import blockdb._grpc_client as grpc_client  # noqa: F401  # injects the pb2 path

import common_pb2  # noqa: E402
import batch_pb2  # noqa: E402
import batch_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client import rate_limit  # noqa: E402
from blockdb._grpc_client.blockdb import _serde  # noqa: E402
from blockdb._time_str import to_rfc3339 as _to_rfc3339  # noqa: E402

# Upload timeout for a single PUT (seconds). The upload sends the whole object in one go, so give
# bulk writes plenty of time.
_UPLOAD_TIMEOUT = 600

# S3 caps a single PutObject at 5 GiB; beyond that multipart is required, which this SDK does not
# implement, so it raises instead.
_MAX_OBJECT_BYTES = 5 * 1024 * 1024 * 1024


def _stub():
    return connection.get_stub("batch_write", batch_pb2_grpc.BatchWriteServiceStub)


def _varint(n: int) -> bytes:
    """base-128 varint encoding, the same convention as Go protodelim's length prefix."""
    out = bytearray()
    while n > 0x7F:
        out.append((n & 0x7F) | 0x80)
        n >>= 7
    out.append(n)
    return bytes(out)


def encode_rows(rows):
    """list[dict] (or any iterable) -> (protodelim byte string, row count).

    A single WriteRow is Clear()ed and reused instead of allocating a message per row; rows may be
    a generator and is iterated only once.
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
            f"the batch write object is {len(buf)} bytes, above the single-upload limit of "
            f"{_MAX_OBJECT_BYTES} bytes; split rows into several jobs"
        )
    return bytes(buf), count


# A time table's schema is fixed, and the server rejects a row that does not carry exactly these
# three columns.
_TIME_COLUMNS = ("id", "time_at", "value")


def _time_at(value) -> str:
    """Time table time_at -> RFC3339 'YYYY-MM-DDTHH:MM:SSZ' (sub-second precision kept when given).

    **Deliberately not bucket-aligned** -- no time table path is. The server buckets every point
    itself (by age: minute buckets within 3 days, hour within 100 days, day beyond) and, when
    several of a job's points land in the same bucket, keeps the one with the largest *unaligned*
    time_at. Rounding here would flatten those to one value and make the winner arbitrary.
    """
    return _to_rfc3339(value, "time_at")


def _time_rows(rows):
    """Validate time-table rows and yield them normalised, one at a time.

    A generator so a large batch is never materialised twice: encode_rows iterates it once while
    serialising.
    """
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            raise TypeError(f"row {index} must be a dict, got {type(row).__name__}")
        if set(row) != set(_TIME_COLUMNS):
            raise ValueError(
                f"row {index} has columns {sorted(row)}, but a time table row must carry exactly "
                f"{list(_TIME_COLUMNS)}"
            )
        nulls = [column for column in _TIME_COLUMNS if row[column] is None]
        if nulls:
            raise ValueError(f"row {index} has null {nulls}; all three columns are required")
        value = row["value"]
        if isinstance(value, bool):
            raise TypeError(f"row {index} value is a bool; a time table value must be a number")
        try:
            float(value)
        except (TypeError, ValueError):
            raise ValueError(
                f"row {index} value {value!r} is not a number; the server stores it as a float"
            ) from None
        yield {"id": row["id"], "time_at": _time_at(row["time_at"]), "value": value}


def upload(data_url: str, payload: bytes) -> None:
    """PUT the serialised object to the presigned url.

    The presigned url only signs the host, so extra request headers do not affect the signature. A
    failure raises: the job stays prepared, the server expires it after 4h, and retrying just means
    going through init again.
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
    except urllib.error.HTTPError as e:  # S3 error bodies are XML; include them, they help
        body = e.read(4096).decode("utf-8", "replace")
        raise RuntimeError(f"batch write upload failed: HTTP {e.code} {body}") from e
    except urllib.error.URLError as e:
        raise RuntimeError(f"batch write upload failed: {e.reason}") from e
    if not 200 <= status < 300:
        raise RuntimeError(f"batch write upload failed: HTTP {status}")


# ---------- the three RPCs ----------

def init_write_job(table_id: str, strategy: str, bundle=None, condition=None, update_columns=None):
    """Create a job and return (job_id, data_url).

    strategy names the oneof the job is bound to and has to match the table's type, which the
    server checks:
      "block_overwrite" -- a block table, overwriting the whole `bundle`;
      "normal_upsert"   -- a normal (L1) table, where condition is the same
                           (column, 'if_smaller'|'if_larger') as in upsert_rows and update_columns
                           is described in batch_upsert_rows;
      "time_upsert"     -- a time table; no parameters of its own, the schema being fixed.
    """
    req = batch_pb2.InitWriteJobRequest(table_id=table_id)
    if strategy == "block_overwrite":
        req.block_overwrite.block_bundle = bundle
    elif strategy == "normal_upsert":
        req.normal_upsert.SetInParent()  # the oneof must be selected even without condition / update_columns
        cond = _serde.build_upsert_condition(condition)
        if cond is not None:
            req.normal_upsert.condition.CopyFrom(cond)
        if update_columns:
            req.normal_upsert.update_columns.extend(update_columns)
    elif strategy == "time_upsert":
        req.time_upsert.SetInParent()  # an empty message, but the oneof still has to be selected
    else:
        raise ValueError(f"unknown batch write strategy: {strategy!r}")
    # Rate-limited by the proxy (see rate_limit). A rejection means no job was created at all --
    # unlike a failure further along, it leaves nothing prepared behind to expire.
    resp = rate_limit.call("InitWriteJob", lambda: _stub().InitWriteJob(req))
    return resp.job_id, resp.data_url


def commit_write_job(table_id: str, job_id: str, row_count: int) -> str:
    """Tell the server the object has been uploaded. It headObjects the object and moves the job to
    submitted."""
    req = batch_pb2.CommitWriteJobRequest(
        table_id=table_id,
        job_id=job_id,
        file=batch_pb2.FileInfo(row_count=row_count),
    )
    return _stub().CommitWriteJob(req).job_id


def cancel_write_job(table_id: str, job_id: str) -> str:
    """Idempotent cancellation: only meaningful for a submitted job. A terminal one
    (succeed/failed/cancelled/expired) returns success, while a prepared one raises (it has not been
    submitted, so just let it expire)."""
    req = batch_pb2.CancelWriteJobRequest(table_id=table_id, job_id=job_id)
    return _stub().CancelWriteJob(req).job_id


# ---------- orchestration ----------

def batch_upsert_block_bundle(table_id: str, bundle: int, rows) -> str:
    """init -> upload -> commit in one call, returning the job_id.

    Serialisation happens before init, so bad row data does not leave an idle prepared job on the
    server.
    """
    payload, row_count = encode_rows(rows)
    job_id, data_url = init_write_job(table_id, "block_overwrite", bundle=bundle)
    upload(data_url, payload)
    return commit_write_job(table_id, job_id, row_count)


def batch_upsert_rows(table_id: str, rows, condition=None, update_columns=None) -> str:
    """Bulk upsert for a normal (L1) table: again init -> upload -> commit, returning the job_id.

    When update_columns is empty the server infers the non-id columns to update from the first row;
    when given, only those columns are updated and rows must then contain no columns beyond them
    (one extra column fails the job). The condition column must be in update_columns (that one is
    validated by InitWriteJob itself and raises InvalidArgument straight away).
    """
    payload, row_count = encode_rows(rows)
    job_id, data_url = init_write_job(
        table_id, "normal_upsert", condition=condition, update_columns=update_columns)
    upload(data_url, payload)
    return commit_write_job(table_id, job_id, row_count)


def batch_upsert_time_rows(table_id: str, rows) -> str:
    """Bulk write for a time table: init -> upload -> commit, returning the job_id.

    Rows are {id, time_at, value} points, validated and normalised by _time_rows before the upload
    so a bad row raises here instead of failing the whole job silently on the server.

    What the server then does with one job's points, per id (it reads nothing back from the table,
    so this is decided by the upload alone):
      - every point is snapped onto a bucket, by age -- minute within 3 days, hour within 100 days,
        day beyond. Several points in one bucket collapse to the one with the largest time_at, so
        writing history at a finer resolution than its bucket keeps only the last point per bucket;
      - among what is left, a point whose successor moved by less than 0.1% is dropped as
        redundant, and its bucket is deleted from the archive (only inside the 3-day window; older
        buckets are the offline compactor's business);
      - the survivors go to the archive, and the newest one also to the main table, which is
        guarded by GREATEST(time_at): a late job carrying old points cannot move a newer value
        back.
    Compaction never spans jobs, so keep one id's time range inside one job -- and out of two
    concurrent jobs, which the worker does run in parallel for the same table.
    """
    payload, row_count = encode_rows(_time_rows(rows))
    job_id, data_url = init_write_job(table_id, "time_upsert")
    upload(data_url, payload)
    return commit_write_job(table_id, job_id, row_count)
