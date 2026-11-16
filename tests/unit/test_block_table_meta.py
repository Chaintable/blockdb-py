"""get_block_table / list_block_tables: the block table's heights reach the caller, including the
online start height that tells bundle-only blocks from the ones readable one at a time."""

import pytest

from blockdb._grpc_client.blockdb import meta

import block_meta_pb2


class _Stub:
    def __init__(self, tables):
        self.tables = tables

    def GetBlockTable(self, req):
        table = next(t for t in self.tables if t.id == req.table_id)
        return block_meta_pb2.GetBlockTableResponse(
            block_table_metadata=block_meta_pb2.BlockTableMetadata(block_table=table))

    def ListBlockTables(self, req):
        return block_meta_pb2.ListBlockTablesResponse(tables=self.tables)


@pytest.fixture
def stub(monkeypatch):
    s = _Stub([
        block_meta_pb2.BlockTable(id="chain.trace.base", type="event", chain_id="base",
                                  start_height=1, online_start_height=26357001),
        block_meta_pb2.BlockTable(id="demo.derived", type="state", chain_id="base"),
    ])
    monkeypatch.setattr(meta.connection, "get_stub", lambda kind, cls: s)
    return s


def test_get_block_table_carries_online_start_height(stub):
    table = meta.get_block_table("chain.trace.base")["block_table"]
    assert table["start_height"] == 1
    assert table["online_start_height"] == 26357001


def test_table_without_online_window_reports_zero(stub):
    assert meta.get_block_table("demo.derived")["block_table"]["online_start_height"] == 0


def test_list_block_tables_carries_online_start_height(stub):
    got = {t["id"]: t["online_start_height"] for t in meta.list_block_tables()}
    assert got == {"chain.trace.base": 26357001, "demo.derived": 0}
