"""Real 实现：blockDB Table RPC 封装.

依赖 pb2：common / l1 / l2。Value wrap 走 _serde；ResultSet → list[dict] 同样走 _serde。
Phase 4 会把 LogicalType 接入 ResultSet 反序列化（目前按 Value oneof 朴素还原）。

服务端按 service 拆端口（见 connection.py 注释），所以每个 stub 拨自己的 channel。
"""

import blockdb._grpc_client as grpc_client  # noqa: F401  # 注入 pb2 path

import common_pb2  # noqa: E402
import l1_pb2  # noqa: E402
import l1_pb2_grpc  # noqa: E402
import l2_pb2  # noqa: E402
import l2_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client.blockdb import _serde  # noqa: E402


# ---------- Table Read (port 8009) ----------

def get_row(table_id: str, row_id) -> dict:
    stub = l1_pb2_grpc.TableReadServiceStub(connection.table_read_channel())
    req = l1_pb2.GetRowRequest(table_id=table_id, row_id=_serde.py_to_value(row_id))
    resp = stub.GetRow(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


def batch_get_rows(table_id: str, row_ids) -> list:
    stub = l1_pb2_grpc.TableReadServiceStub(connection.table_read_channel())
    req = l1_pb2.BatchGetRowsRequest(
        table_id=table_id,
        row_ids=[_serde.py_to_value(r) for r in row_ids],
    )
    resp = stub.BatchGetRows(req)
    return _serde.resultset_to_rows(resp.result)


def filter_rows(table_id: str, filters: str = "", order_by: str = "",
                limit: int = 0, offset: int = 0) -> list:
    stub = l1_pb2_grpc.TableReadServiceStub(connection.table_read_channel())
    req = l1_pb2.FilterRowsRequest(
        table_id=table_id, filters=filters, order_by=order_by,
        limit=limit, offset=offset,
    )
    resp = stub.FilterRows(req)
    return _serde.resultset_to_rows(resp.result)


def scan_iter(table_id: str, by_column: str = "", range_start=None, range_end=None,
              filters: str = "", columns_to_get=None):
    """Server-streaming Scan: 一行一行 yield，避免大表一次性吃光内存。

    每个 ScanResponse 携带一段 ResultSet（含 columns + rows），按 row 拆开 yield。
    """
    stub = l1_pb2_grpc.TableScanServiceStub(connection.table_scan_channel())
    req = l1_pb2.ScanRequest(
        table_id=table_id,
        by_column=by_column or "",
        filters=filters or "",
        columns_to_get=list(columns_to_get or []),
    )
    if range_start is not None:
        req.range_start.CopyFrom(_serde.py_to_value(range_start))
    if range_end is not None:
        req.range_end.CopyFrom(_serde.py_to_value(range_end))
    for resp in stub.Scan(req):
        for row in _serde.resultset_to_rows(resp.result):
            yield row


def scan(table_id: str, by_column: str = "", range_start=None, range_end=None,
         filters: str = "", columns_to_get=None) -> list:
    """Buffered scan：一次性吃完 stream，回 list[dict]。大表请用 scan_iter。"""
    return list(scan_iter(table_id, by_column, range_start, range_end,
                          filters, columns_to_get))


# ---------- Table Write (port 8010) ----------

def upsert_rows(table_id: str, rows: list, sync: bool = False) -> str:
    stub = l1_pb2_grpc.TableWriteServiceStub(connection.table_write_channel())
    req = l1_pb2.UpsertRowsRequest(
        table_id=table_id,
        rows=_serde.rows_to_writerows(rows),
        sync=sync,
    )
    resp = stub.UpsertRows(req)
    return resp.result.job_id


def delete_rows(table_id: str, row_ids, sync: bool = False) -> str:
    stub = l1_pb2_grpc.TableWriteServiceStub(connection.table_write_channel())
    req = l1_pb2.DeleteRowsRequest(
        table_id=table_id,
        row_ids=[_serde.py_to_value(r) for r in row_ids],
        sync=sync,
    )
    resp = stub.DeleteRows(req)
    return resp.result.job_id


# ---------- Block Read (port 8011) ----------

def _block_pb(block) -> "common_pb2.Block":
    pb = common_pb2.Block()
    if block is None:
        return pb
    pb.block_id = getattr(block, "id", "") or ""
    pb.height = getattr(block, "height", 0) or 0
    pb.timestamp = getattr(block, "timestamp", 0) or 0
    return pb


def get_event(table_id: str, event_id, current_block=None) -> dict:
    stub = l2_pb2_grpc.BlockReadServiceStub(connection.block_read_channel())
    req = l2_pb2.GetEventRequest(
        table_id=table_id,
        event_id=_serde.py_to_value(event_id),
        current_block=_block_pb(current_block),
    )
    resp = stub.GetEvent(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


def get_state(table_id: str, state_id, current_block=None) -> dict:
    stub = l2_pb2_grpc.BlockReadServiceStub(connection.block_read_channel())
    req = l2_pb2.GetStateRequest(
        table_id=table_id,
        state_id=_serde.py_to_value(state_id),
        current_block=_block_pb(current_block),
    )
    resp = stub.GetState(req)
    rows = _serde.resultset_to_rows(resp.result)
    return rows[0] if rows else None


# ---------- L2 BlockRead (port 8012) ----------

def get_block_rows(table_id: str, block) -> list:
    stub = l2_pb2_grpc.L2BlockReadServiceStub(connection.block_blockread_channel())
    req = l2_pb2.GetBlockRowsRequest(table_id=table_id, block=_block_pb(block))
    resp = stub.GetBlockRows(req)
    return _serde.resultset_to_rows(resp.result)


# ---------- Block Write (port 19302) ----------

def upsert_block(table_id: str, block, rows: list, sync: bool = False) -> str:
    stub = l2_pb2_grpc.BlockWriteServiceStub(connection.block_write_channel())
    req = l2_pb2.UpsertBlockRequest(
        table_id=table_id,
        block=_block_pb(block),
        rows=_serde.rows_to_writerows(rows),
        sync=sync,
    )
    resp = stub.UpsertBlock(req)
    return resp.result.job_id
