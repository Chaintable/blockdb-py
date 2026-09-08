"""Real implementation: blockDB Table RPC wrappers.

Depends on the common / table / block / time pb2 modules. Value wrapping goes through _serde, as
does ResultSet -> list[dict]. Phase 4 will wire LogicalType into ResultSet deserialisation (for
now values are restored naively from the Value oneof).

The dev environment is deployed "pre-merge", split per service (see connection.py and the blockdb
dev deployment notes under docs/), so the stubs are still per-layer (TableReadService and friends)
and the matching channel is picked by kind.
"""

import blockdb._grpc_client as grpc_client  # noqa: F401  # injects the pb2 path

import common_pb2  # noqa: E402
import table_pb2  # noqa: E402
import table_pb2_grpc  # noqa: E402
import block_pb2  # noqa: E402
import block_pb2_grpc  # noqa: E402
import time_pb2  # noqa: E402
import time_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client import rate_limit  # noqa: E402
from blockdb._grpc_client.blockdb import _serde  # noqa: E402


# ---------- Table Read ----------

def get_row(table_id: str, row_id) -> dict:
    stub = connection.get_stub("table_read", table_pb2_grpc.TableReadServiceStub)
    req = table_pb2.GetRowRequest(table_id=table_id, row_id=_serde.py_to_value(row_id))
    resp = stub.GetRow(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


def batch_get_rows(table_id: str, row_ids) -> list:
    stub = connection.get_stub("table_read", table_pb2_grpc.TableReadServiceStub)
    req = table_pb2.BatchGetRowsRequest(
        table_id=table_id,
        row_ids=[_serde.py_to_value(r) for r in row_ids],
    )
    # Rate-limited by the proxy (see rate_limit): waits and retries instead of failing the read.
    resp = rate_limit.call("BatchGetRows", lambda: stub.BatchGetRows(req))
    return _serde.resultset_to_rows(resp.result)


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

def upsert_rows(table_id: str, rows: list, sync: bool = False, condition=None) -> str:
    """With condition=(column, "if_smaller"|"if_larger") this uses the server-side conditional upsert."""
    stub = connection.get_stub("table_write", table_pb2_grpc.TableWriteServiceStub)
    req = table_pb2.UpsertRowsRequest(
        table_id=table_id,
        rows=_serde.rows_to_writerows(rows),
        condition=_serde.build_upsert_condition(condition),
        sync=sync,
    )
    # Rate-limited by the proxy (see rate_limit); a rejection never reached blockDB, so the retry
    # is not a second write.
    resp = rate_limit.call("UpsertRows", lambda: stub.UpsertRows(req))
    return resp.result.job_id


def delete_rows(table_id: str, row_ids, sync: bool = False) -> str:
    stub = connection.get_stub("table_write", table_pb2_grpc.TableWriteServiceStub)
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
    pb.timestamp = getattr(block, "timestamp", "") or ""
    return pb


def get_event(table_id: str, event_id, current_block=None) -> dict:
    stub = connection.get_stub("block_read", block_pb2_grpc.BlockReadServiceStub)
    req = block_pb2.GetEventRequest(
        table_id=table_id,
        event_id=_serde.py_to_value(event_id),
        current_block=_block_pb(current_block),
    )
    resp = stub.GetEvent(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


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
        current_block=_block_pb(current_block),
    )
    resp = stub.GetState(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


# ---------- L2 BlockRead ----------

def get_block_rows(table_id: str, block) -> list:
    stub = connection.get_stub(
        "block_blockread",
        block_pb2_grpc.L2BlockReadServiceStub,
    )
    req = block_pb2.GetBlockRowsRequest(table_id=table_id, block=_block_pb(block))
    resp = stub.GetBlockRows(req)
    return _serde.resultset_to_rows(resp.result)


# ---------- Block Write ----------

def upsert_block(table_id: str, block, rows: list, sync: bool = False) -> str:
    stub = connection.get_stub("block_write", block_pb2_grpc.BlockWriteServiceStub)
    req = block_pb2.UpsertBlockRequest(
        table_id=table_id,
        block=_block_pb(block),
        rows=_serde.rows_to_writerows(rows),
        sync=sync,
    )
    # Rate-limited by the proxy (see rate_limit); rejected before reaching blockDB, safe to retry.
    resp = rate_limit.call("UpsertBlock", lambda: stub.UpsertBlock(req))
    return resp.result.job_id


# ---------- Time Read ----------

def get_value(table_id: str, row_id: str, time_at: str) -> dict:
    """Look up an object's state in a given time bucket. Per the proto, row_id / time_at are bare strings."""
    stub = connection.get_stub("time_read", time_pb2_grpc.TimeReadServiceStub)
    req = time_pb2.GetValueRequest(table_id=table_id, row_id=row_id, time_at=time_at)
    resp = stub.GetValue(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


# ---------- Time Write ----------

def upsert_time_rows(table_id: str, time_at: str, rows: list, sync: bool = False) -> str:
    """Bulk upsert of many rows into one time bucket. A time_at inside a row is ignored by the server."""
    stub = connection.get_stub("time_write", time_pb2_grpc.TimeWriteServiceStub)
    req = time_pb2.UpsertTimeRowsRequest(
        table_id=table_id,
        time_at=time_at,
        rows=_serde.rows_to_writerows(rows),
        sync=sync,
    )
    # Rate-limited by the proxy (see rate_limit); rejected before reaching blockDB, safe to retry.
    resp = rate_limit.call("UpsertTimeRows", lambda: stub.UpsertTimeRows(req))
    return resp.result.job_id
