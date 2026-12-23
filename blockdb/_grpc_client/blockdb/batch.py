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

Block table row format requirements (violating them makes the job fail without recording a reason
in the `_write` table):
- every row carries `block_height` + `block_id` + `block_timestamp`; the server does not fill them
  in by height;
- HASH / TXID columns need valid 32-character hex (the server stores them as binary and checks the
  got/want length).

Time table row format requirements: exactly the three fixed columns `id` + `time_at` + `value`, all
non-null, with `time_at` a string. They are checked here in _time_rows rather than left to the
server, because a time table's `_write` has no error_message column at all: a rejected row turns
the whole job into a bare `failed` with no reason anywhere.
"""

import random
import re
import struct as _struct
import sys
import time
import urllib.error
import urllib.request

import grpc

import blockdb._grpc_client as grpc_client  # noqa: F401  # injects the pb2 path

import common_pb2  # noqa: E402
import batch_pb2  # noqa: E402
import batch_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client import backpressure  # noqa: E402
from blockdb._grpc_client.blockdb import _serde  # noqa: E402
from blockdb._time_str import to_rfc3339 as _to_rfc3339  # noqa: E402

# Upload timeout for a single PUT (seconds). The upload sends the whole object in one go, so give
# bulk writes plenty of time.
_UPLOAD_TIMEOUT = 600

# Retrying a failed PUT. S3 answers a burst of uploads with 503 Slow Down, and one such answer used
# to fail the whole write: the job stayed prepared and expired 4h later. PUT to a presigned url is
# idempotent (the same key is overwritten, and commit only happens after a success), so a transient
# failure is retried: 5xx, 408/429, and connection-level errors. A 4xx such as 403 (an expired or
# bad signature) would answer the same again and is raised at once.
_UPLOAD_ATTEMPTS = 6                # 5 retries, sleeping ~1+2+4+8+16s between them
_UPLOAD_RETRY_BASE_S = 1.0
# The url is signed for 1h from init. Past this much time spent uploading, no new attempt is
# started, so the last one (up to _UPLOAD_TIMEOUT long) still ends inside the signature.
_UPLOAD_RETRY_WINDOW_S = 45 * 60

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


def _too_big(size: int) -> ValueError:
    gib = 1024 ** 3
    return ValueError(
        f"these rows come to {size / gib:.1f} GB once encoded, over the "
        f"{_MAX_OBJECT_BYTES / gib:.0f} GB one batch_write() can upload; split them over several "
        f"batch_write() calls")


def encode_rows(rows):
    """list[dict] (or any iterable) -> (protodelim bytes as a bytearray, row count).

    A single WriteRow is Clear()ed and reused instead of allocating a message per row; rows may be
    a generator and is iterated only once.
    """
    buf = bytearray()
    count = 0
    row_pb = common_pb2.WriteRow()
    for row in rows:
        row_pb.Clear()
        # Fills the map in place; allocating a Value per cell and CopyFrom-ing it in took about
        # 40% of the encode. Same bytes.
        try:
            _serde.set_row_fields(row_pb, row)
        except _serde.UnsupportedValue as e:
            raise _serde.in_row(e, count) from None
        payload = row_pb.SerializeToString()
        buf += _varint(len(payload))
        buf += payload
        count += 1
    if len(buf) > _MAX_OBJECT_BYTES:
        raise _too_big(len(buf))
    # The bytearray itself, not bytes(buf): that copy doubled the peak memory of an upload that
    # can run to gigabytes. urllib sends any bytes-like object.
    return buf, count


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

    A generator so a large batch is never materialised twice: encode_time_rows iterates it once
    while serialising.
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


_INT64_MIN, _INT64_MAX = -(1 << 63), (1 << 63) - 1


def _map_entry(key_part: bytes, value_pb: bytes) -> bytes:
    """One `fields` map entry of a WriteRow: tag 1, then {key: tag 1, value: tag 2}."""
    entry = key_part + b"\x12" + _varint(len(value_pb)) + value_pb
    return b"\x0a" + _varint(len(entry)) + entry


def _string_value(s: str) -> bytes:
    raw = s.encode("utf-8")
    return b"\x0a" + _varint(len(raw)) + raw  # Value.string_value = 1


def _scalar_value(v):
    """A Value's bytes for the types a time row's id and value take, or None for anything else.

    Mirrors _serde.py_to_value for str / int / float; bool (an int subclass) and every other type
    return None so the caller falls back to protobuf, which keeps its conversions and its errors.
    """
    t = type(v)
    if t is str:
        return _string_value(v)
    if t is int:
        if not _INT64_MIN <= v <= _INT64_MAX:
            return None  # py_to_value writes these as decimal strings
        return b"\x10" + _varint(v & 0xFFFFFFFFFFFFFFFF)  # Value.int_value = 2, two's complement
    if t is float:
        return b"\x19" + _struct.pack("<d", v)  # Value.double_value = 3, fixed64
    return None


_ID_KEY = b"\x0a\x02id"
_TIME_AT_KEY = b"\x0a\x07time_at"
_VALUE_KEY = b"\x0a\x05value"
# The value entry of a float, up to its 8 bytes: entry length 18, key, Value length 9, double tag.
_FLOAT_VALUE_ENTRY = b"\x0a\x12" + _VALUE_KEY + b"\x12\x09\x19"


def encode_time_rows(rows):
    """encode_rows for normalised time rows ({id, time_at, value}, as _time_rows yields them).

    Same output as encode_rows (the map entries may come in another order, which carries no
    meaning), but the bytes are written by hand: building a WriteRow per row through the protobuf
    API was most of what is left of a batch write's client time once time_at parsing got cheap.
    time_at's entry is cached, since a batch usually repeats one instant. A row whose id or value
    is of a type not handled here goes through protobuf as before.
    """
    buf = bytearray()
    count = 0
    time_at_entries = {}
    row_pb = common_pb2.WriteRow()
    pack_double = _struct.Struct("<d").pack
    for row in rows:
        row_id = row["id"]
        value = row["value"]
        time_at_entry = time_at_entries.get(row["time_at"])
        # The usual row -- a short string id, a float value, a time_at seen before -- inlined: every
        # length then fits in one byte, and the helper calls below were most of the cost.
        if type(row_id) is str and type(value) is float and time_at_entry is not None:
            raw = row_id.encode("utf-8")
            n = len(raw)
            if n < 120:
                id_entry = (b"\x0a" + bytes((n + 8,)) + b"\x0a\x02id\x12" + bytes((n + 2,))
                            + b"\x0a" + bytes((n,)) + raw)
                payload = id_entry + time_at_entry + _FLOAT_VALUE_ENTRY + pack_double(value)
                buf += bytes((len(payload),)) if len(payload) < 0x80 else _varint(len(payload))
                buf += payload
                count += 1
                continue
        id_pb = _scalar_value(row_id)
        value_pb = _scalar_value(value)
        if id_pb is None or value_pb is None:
            row_pb.Clear()
            for key, value in row.items():
                try:
                    row_pb.fields[key].CopyFrom(_serde.py_to_value(value))
                except _serde.UnsupportedValue:
                    raise _serde.in_row(_serde.UnsupportedValue(value, key), count) from None
            payload = row_pb.SerializeToString()
        else:
            time_at = row["time_at"]
            time_at_entry = time_at_entries.get(time_at)
            if time_at_entry is None:
                time_at_entry = _map_entry(_TIME_AT_KEY, _string_value(time_at))
                if len(time_at_entries) < 4096:
                    time_at_entries[time_at] = time_at_entry
            payload = (_map_entry(_ID_KEY, id_pb) + time_at_entry
                       + _map_entry(_VALUE_KEY, value_pb))
        buf += _varint(len(payload))
        buf += payload
        count += 1
    if len(buf) > _MAX_OBJECT_BYTES:
        raise _too_big(len(buf))
    return buf, count  # not bytes(buf), see encode_rows


class _UploadError(RuntimeError):
    """One failed PUT; `retryable` says whether another attempt could go differently."""

    def __init__(self, message: str, retryable: bool):
        super().__init__(message)
        self.retryable = retryable


def _put(data_url: str, payload: bytes, what: str) -> None:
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
        raise _UploadError(f"{what} failed: HTTP {e.code} {body}",
                           retryable=e.code >= 500 or e.code in (408, 429)) from e
    except urllib.error.URLError as e:
        raise _UploadError(f"{what} failed: {e.reason}", retryable=True) from e
    except OSError as e:  # a timeout or reset mid-transfer, raised outside URLError
        raise _UploadError(f"{what} failed: {type(e).__name__}: {e}",
                           retryable=True) from e
    if not 200 <= status < 300:
        raise _UploadError(f"{what} failed: HTTP {status}", retryable=False)


def upload(data_url: str, payload: bytes, table_id: str = "") -> None:
    """PUT the serialised object to the presigned url, retrying a transient failure.

    The presigned url only signs the host, so extra request headers do not affect the signature. A
    failure that outlives the retries raises: the job stays prepared, the server expires it after
    4h, and retrying just means going through init again.
    """
    what = f"batch_write() upload for {table_id}" if table_id else "batch_write() upload"
    started = time.monotonic()
    delay = _UPLOAD_RETRY_BASE_S
    for attempt in range(1, _UPLOAD_ATTEMPTS + 1):
        try:
            _put(data_url, payload, what)
            return
        except _UploadError as e:
            if (not e.retryable or attempt == _UPLOAD_ATTEMPTS
                    or time.monotonic() - started + delay > _UPLOAD_RETRY_WINDOW_S):
                # Nothing was submitted: the job stays prepared and expires on its own, so the
                # only thing for the caller to do is run the same call again.
                raise _UploadError(f"{e} -- nothing was written; calling batch_write() again "
                                   f"starts a new upload", e.retryable) from e
            print(f"[blockdb] {e} -- retrying the upload in {delay:.0f}s "
                  f"(attempt {attempt}/{_UPLOAD_ATTEMPTS})", file=sys.stderr, flush=True)
        time.sleep(random.uniform(delay / 2, delay))
        delay *= 2


# ---------- the three RPCs ----------

def init_write_job(table_id: str, strategy: str, bundle=None, condition=None):
    """Create a job and return (job_id, data_url).

    strategy names the oneof the job is bound to and has to match the table's type, which the
    server checks:
      "block_overwrite" -- a block table, overwriting the whole `bundle`;
      "normal_upsert"   -- a normal (L1) table, where condition is the same
                           (column, IF_SMALLER|IF_LARGER) as in upsert_rows;
      "time_upsert"     -- a time table; no parameters of its own, the schema being fixed.
    """
    req = batch_pb2.InitWriteJobRequest(table_id=table_id)
    if strategy == "block_overwrite":
        req.block_overwrite.block_bundle = bundle
    elif strategy == "normal_upsert":
        req.normal_upsert.SetInParent()  # the oneof must be selected even without a condition
        cond = _serde.build_upsert_condition(condition)
        if cond is not None:
            req.normal_upsert.condition.CopyFrom(cond)
    elif strategy == "time_upsert":
        req.time_upsert.SetInParent()  # an empty message, but the oneof still has to be selected
    else:
        raise ValueError(f"unknown batch write strategy: {strategy!r}")
    # Rate-limited by the proxy (see backpressure). A rejection means no job was created at
    # all -- unlike a failure further along, it leaves nothing prepared behind to expire.
    # Batch write does not go through the async queue, so the queue signal cannot appear here.
    resp = backpressure.call("InitWriteJob", lambda: _stub().InitWriteJob(req))
    return resp.job_id, resp.data_url


# Retrying the commit. It is the last step, after the upload: failing it on one blip (the proxy
# restarting, a single slow answer) threw the whole upload away -- the job sat prepared until it
# expired 4h later and the caller had to encode and upload everything again. Committing the same
# job twice is safe server-side: a job already submitted is re-checked and accepted again.
_COMMIT_ATTEMPTS = 5                 # 4 retries, sleeping ~1+2+4+8s between them
_COMMIT_RETRY_BASE_S = 1.0
_COMMIT_TRANSIENT = frozenset({
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
    grpc.StatusCode.ABORTED,
    grpc.StatusCode.INTERNAL,
})
# A retry can find the first attempt did land after all (only its answer was lost) and the import
# has already picked the job up. Code 22 reports this in job_status. Older servers
# only include the state in the message. This confirms submission, not job success.
_COMMIT_LANDED = re.compile(r"in state (running|succeed|failed)\b")


def _commit_landed(err):
    detail = backpressure._rpc_detail(err)
    if isinstance(detail, common_pb2.BizError):
        if detail.code == common_pb2.BIZ_ERROR_CODE_BATCH_JOB_STATE_CONFLICT:
            return detail.job_status in ("running", "succeed", "failed")
        if detail.code != common_pb2.BIZ_ERROR_CODE_QUERY_REJECTED:
            return False
    elif detail is not None:
        return False
    # Older servers used QUERY_REJECTED or no marker for job state errors.
    return bool(_COMMIT_LANDED.search(err.details() or ""))


def commit_write_job(table_id: str, job_id: str, row_count: int) -> str:
    """Tell the server the object has been uploaded. It headObjects the object and moves the job to
    submitted. A transient failure is retried (see _COMMIT_ATTEMPTS)."""
    req = batch_pb2.CommitWriteJobRequest(
        table_id=table_id,
        job_id=job_id,
        file=batch_pb2.FileInfo(row_count=row_count),
    )
    delay = _COMMIT_RETRY_BASE_S
    for attempt in range(1, _COMMIT_ATTEMPTS + 1):
        try:
            return _stub().CommitWriteJob(req).job_id
        except grpc.RpcError as e:
            if (attempt > 1 and e.code() == grpc.StatusCode.FAILED_PRECONDITION
                    and _commit_landed(e)):
                return job_id
            if e.code() not in _COMMIT_TRANSIENT or attempt == _COMMIT_ATTEMPTS:
                raise
            print(f"[blockdb] batch_write() commit for {table_id} failed ({e.code().name}: "
                  f"{e.details()}) -- the upload is kept, retrying the commit in {delay:.0f}s "
                  f"(attempt {attempt}/{_COMMIT_ATTEMPTS})", file=sys.stderr, flush=True)
        time.sleep(random.uniform(delay / 2, delay))
        delay *= 2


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
    upload(data_url, payload, table_id)
    return commit_write_job(table_id, job_id, row_count)


def batch_upsert_rows(table_id: str, rows, condition=None) -> str:
    """Bulk upsert for a normal (L1) table: again init -> upload -> commit, returning the job_id.

    The server infers the non-id columns to update from the **first** row and rejects any later
    row whose columns differ; NormalTable.batch_write checks the same thing up front so the
    mismatch is reported before anything is uploaded.
    """
    payload, row_count = encode_rows(rows)
    job_id, data_url = init_write_job(
        table_id, "normal_upsert", condition=condition)
    upload(data_url, payload, table_id)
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
    payload, row_count = encode_time_rows(_time_rows(rows))
    job_id, data_url = init_write_job(table_id, "time_upsert")
    upload(data_url, payload, table_id)
    return commit_write_job(table_id, job_id, row_count)
