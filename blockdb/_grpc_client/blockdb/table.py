"""Real implementation: blockDB Table RPC wrappers.

Depends on the common / table / block / time pb2 modules. Value wrapping goes through _serde, as
does ResultSet -> list[dict]. Phase 4 will wire LogicalType into ResultSet deserialisation (for
now values are restored naively from the Value oneof).

The dev environment is deployed "pre-merge", split per service (see connection.py and the blockdb
dev deployment notes under docs/), so the stubs are still per-layer (TableReadService and friends)
and the matching channel is picked by kind.
"""

import blockdb._grpc_client as grpc_client  # noqa: F401  # injects the pb2 path

import table_pb2  # noqa: E402
import table_pb2_grpc  # noqa: E402
import block_pb2  # noqa: E402
import block_pb2_grpc  # noqa: E402
import time_pb2  # noqa: E402
import time_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client import backpressure  # noqa: E402
from blockdb._grpc_client.blockdb import _serde  # noqa: E402


# ---------- Table Read ----------

def get_row(table_id: str, row_id) -> dict:
    stub = connection.get_stub("table_read", table_pb2_grpc.TableReadServiceStub)
    req = table_pb2.GetRowRequest(table_id=table_id, row_id=_serde.py_to_value(row_id))
    resp = stub.GetRow(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


def batch_get_rows(table_id: str, row_ids) -> list:
    """One entry per requested id, in request order; a miss is None."""
    stub = connection.get_stub("table_read", table_pb2_grpc.TableReadServiceStub)

    def send(chunk):
        req = table_pb2.BatchGetRowsRequest(
            table_id=table_id,
            row_ids=[_serde.py_to_value(r) for r in chunk],
        )
        # Rate-limited by the proxy (see backpressure): waits and retries instead of failing the read.
        return backpressure.call("BatchGetRows", lambda: stub.BatchGetRows(req))

    return _batched(row_ids, send)


def filter_rows(table_id: str, filters: str = "", order_by: str = "",
                limit: int = 0, offset: int = 0) -> list:
    stub = connection.get_stub("table_read", table_pb2_grpc.TableReadServiceStub)
    req = table_pb2.FilterRowsRequest(
        table_id=table_id, filters=filters, order_by=order_by,
        limit=limit, offset=offset,
    )
    resp = stub.FilterRows(req)
    return _serde.resultset_to_rows(resp.result)


def scan_iter(sql: str):
    """Server-streaming Scan: yields row by row so a large table does not eat all the memory at once.

    Server proto: `message ScanRequest { string sql = 1; }`. The whole SQL is assembled by the
    caller and this wrapper just forwards it.
    """
    stub = connection.get_stub("table_scan", table_pb2_grpc.TableScanServiceStub)
    req = table_pb2.ScanRequest(sql=sql)
    for resp in stub.Scan(req):
        for row in _serde.resultset_to_rows(resp.result):
            yield row


def scan(sql: str) -> list:
    """Buffered scan: consumes the whole stream and returns list[dict]. Use scan_iter for large tables."""
    return list(scan_iter(sql))


# ---------- Table Write ----------

def upsert_rows(table_id: str, rows: list, condition=None) -> str:
    """With condition=(column, IF_SMALLER|IF_LARGER) this uses the server-side conditional upsert."""
    stub = connection.get_stub("table_write", table_pb2_grpc.TableWriteServiceStub)
    req = table_pb2.UpsertRowsRequest(
        table_id=table_id,
        condition=_serde.build_upsert_condition(condition),
    )
    _serde.add_writerows(req.rows, rows)
    # Waits out the proxy's rate limit and the server's per-table write queue (see backpressure);
    # both reject before anything is written, so the retry is not a second write.
    resp = backpressure.call("UpsertRows", lambda: stub.UpsertRows(req), table_id=table_id)
    return resp.result.job_id


def delete_rows(table_id: str, row_ids) -> str:
    stub = connection.get_stub("table_write", table_pb2_grpc.TableWriteServiceStub)
    req = table_pb2.DeleteRowsRequest(
        table_id=table_id,
        row_ids=[_serde.py_to_value(r) for r in row_ids],
    )
    resp = stub.DeleteRows(req)
    return resp.result.job_id


# ---------- Block Read ----------

def _block_id(block) -> str:
    """Anchor -> the block id to send.

    The wire takes a plain `block_id` and the server resolves the height and
    timestamp behind it. An object is accepted too and contributes only its id,
    which is all any of these calls ever needed from it: `WorldStateReadyEvent`
    (what Subscribe yields) spells it `block_id`, and the older Block spelled
    it `id`.

    An object with neither raises rather than answering "". Empty means "no
    anchor", i.e. read the latest state / write with no block, so guessing it
    here would turn a wrong object into a silently different query.
    """
    if block is None:
        return ""
    if isinstance(block, str):
        return block
    for attr in ("block_id", "id"):
        value = getattr(block, attr, None)
        if value:
            return str(value)
    raise TypeError(
        f"expected a block id, or an object carrying one (block_id / id), got "
        f"{type(block).__name__}. Passing something else would read as 'no anchor' -- the latest "
        "state rather than this block.")


# The server takes at most this many ids in one batch read (maxBatchReadIDs in blockdb, the same
# for all four batch reads) and rejects a longer list outright. That cap is the server's business,
# not the caller's, so get_many splits a longer list itself instead of making every caller chunk.
MAX_BATCH_READ_IDS = 1000


def _batched(ids, send) -> list:
    """Run a batch read in requests of at most MAX_BATCH_READ_IDS ids and join the answers.

    `send(chunk)` makes one request and returns its response. The result is what a single request
    would have answered: one entry per id, in request order, a miss as None.

    The chunks are separate reads, one after another. A read anchored at a block answers the same
    either way; a read of the latest value (a normal table) may see a write land between two chunks.
    A chunk that fails fails the whole call: handing back the chunks that did succeed would leave
    the failed ids looking like misses. An empty list answers [] without a request.
    """
    ids = list(ids)
    out = []
    for start in range(0, len(ids), MAX_BATCH_READ_IDS):
        chunk = ids[start:start + MAX_BATCH_READ_IDS]
        out.extend(_align(send(chunk), len(chunk)))
    return out


def _align(resp, requested: int) -> list:
    """Batch read response -> one entry per requested id, in request order.

    The server answers with the matched rows plus a `found` flag per requested
    id; walking them together puts a None where an id had no row. A server that
    does not report `found` cannot be aligned at all -- the rows carry no
    request position -- so that is an error rather than a guess.
    """
    rows = _serde.resultset_to_rows(resp.result)
    found = list(resp.found)
    if len(found) != requested:
        raise RuntimeError(
            f"the server answered {len(found)} alignment flags for {requested} ids; "
            "it is too old for get_many, which needs one flag per requested id"
        )
    out = []
    cursor = 0
    for hit in found:
        if hit:
            out.append(rows[cursor])
            cursor += 1
        else:
            out.append(None)
    return out


def get_event(table_id: str, event_id, current_block=None) -> dict:
    stub = connection.get_stub("block_read", block_pb2_grpc.BlockReadServiceStub)
    req = block_pb2.GetEventRequest(
        table_id=table_id,
        event_id=_serde.py_to_value(event_id),
        block_id=_block_id(current_block),
    )
    resp = stub.GetEvent(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


def batch_get_events(table_id: str, event_ids, current_block=None) -> list:
    """One entry per requested event id, in request order; a miss is None."""
    stub = connection.get_stub("block_read", block_pb2_grpc.BlockReadServiceStub)
    block_id = _block_id(current_block)

    def send(chunk):
        req = block_pb2.BatchGetEventsRequest(
            table_id=table_id,
            event_ids=[_serde.py_to_value(e) for e in chunk],
            block_id=block_id,
        )
        # The proxy does not limit this one yet, but it is the same shape as BatchGetRows,
        # which it does; the wrapper costs nothing until it starts.
        return backpressure.call("BatchGetEvents", lambda: stub.BatchGetEvents(req))

    return _batched(event_ids, send)


def get_consensus_height(table_id: str) -> int:
    """A block table's consensus height, straight from the server.

    The server reads `<table_id>._height` itself and honours the table's start_height: a coverage
    whose first range starts above start_height (nothing done from the start block onwards) counts
    as "no consensus" and comes back as 0, same as a table that has never been processed.
    """
    stub = connection.get_stub("block_read", block_pb2_grpc.BlockReadServiceStub)
    req = block_pb2.GetConsensusHeightRequest(table_id=table_id)
    resp = stub.GetConsensusHeight(req)
    return int(resp.consensus_height)


def get_state(table_id: str, state_id, current_block=None) -> dict:
    stub = connection.get_stub("block_read", block_pb2_grpc.BlockReadServiceStub)
    req = block_pb2.GetStateRequest(
        table_id=table_id,
        state_id=_serde.py_to_value(state_id),
        block_id=_block_id(current_block),
    )
    resp = stub.GetState(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


def batch_get_states(table_id: str, state_ids, current_block=None) -> list:
    """One entry per requested state id, in request order; a miss is None."""
    stub = connection.get_stub("block_read", block_pb2_grpc.BlockReadServiceStub)
    block_id = _block_id(current_block)

    def send(chunk):
        req = block_pb2.BatchGetStatesRequest(
            table_id=table_id,
            state_ids=[_serde.py_to_value(s) for s in chunk],
            block_id=block_id,
        )
        # The proxy does not limit this one yet, but it is the same shape as BatchGetRows,
        # which it does; the wrapper costs nothing until it starts.
        return backpressure.call("BatchGetStates", lambda: stub.BatchGetStates(req))

    return _batched(state_ids, send)


# ---------- L2 BlockRead ----------

def get_block_rows(table_id: str, block) -> list:
    stub = connection.get_stub(
        "block_blockread",
        block_pb2_grpc.L2BlockReadServiceStub,
    )
    req = block_pb2.GetBlockRowsRequest(table_id=table_id, block_id=_block_id(block))
    resp = stub.GetBlockRows(req)
    # An unset result means the block has no answer: the chain has no such block, or this table
    # has not processed that height. Set-but-empty means the opposite -- processed, no rows. The
    # two read back identically as a row count, so presence is what has to be tested.
    if not resp.HasField("result"):
        return None
    return _serde.resultset_to_rows(resp.result)


# ---------- Block Write ----------

def upsert_block(table_id: str, block, rows: list) -> str:
    stub = connection.get_stub("block_write", block_pb2_grpc.BlockWriteServiceStub)
    req = block_pb2.UpsertBlockRequest(table_id=table_id, block_id=_block_id(block))
    _serde.add_writerows(req.rows, rows)
    # Waits out the proxy's rate limit and the server's per-table write queue (see
    # backpressure); both reject before reaching the write itself, so a retry is safe.
    resp = backpressure.call("UpsertBlock", lambda: stub.UpsertBlock(req), table_id=table_id)
    return resp.result.job_id


# ---------- Time Read ----------

def get_value(table_id: str, row_id: str, time_at: str) -> dict:
    """Look up an object's state in a given time bucket. Per the proto, row_id / time_at are bare strings."""
    stub = connection.get_stub("time_read", time_pb2_grpc.TimeReadServiceStub)
    req = time_pb2.GetValueRequest(table_id=table_id, row_id=row_id, time_at=time_at)
    resp = stub.GetValue(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


def batch_get_values(table_id: str, row_ids, time_at: str) -> list:
    """One entry per requested row id, in request order; a miss is None."""
    row_ids = [str(r) for r in row_ids]
    stub = connection.get_stub("time_read", time_pb2_grpc.TimeReadServiceStub)

    def send(chunk):
        req = time_pb2.BatchGetValuesRequest(table_id=table_id, row_ids=chunk, time_at=time_at)
        # The proxy does not limit this one yet, but it is the same shape as BatchGetRows,
        # which it does; the wrapper costs nothing until it starts.
        return backpressure.call("BatchGetValues", lambda: stub.BatchGetValues(req))

    return _batched(row_ids, send)


# ---------- Time Write ----------

def upsert_time_rows(table_id: str, time_at: str, rows: list) -> str:
    """Bulk upsert of many rows into one time bucket. A time_at inside a row is ignored by the server."""
    stub = connection.get_stub("time_write", time_pb2_grpc.TimeWriteServiceStub)
    req = time_pb2.UpsertTimeRowsRequest(table_id=table_id, time_at=time_at)
    _serde.add_writerows(req.rows, rows)
    # Waits out the proxy's rate limit and the server's per-table write queue (see
    # backpressure); both reject before reaching the write itself, so a retry is safe.
    resp = backpressure.call("UpsertTimeRows", lambda: stub.UpsertTimeRows(req),
                             table_id=table_id)
    return resp.result.job_id
