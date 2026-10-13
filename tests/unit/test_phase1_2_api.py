"""The phase 1 / phase 2 public surface: get / get_many, write / batch_write / delete."""

import pytest

from blockdb import (
    EventTable,
    IF_LARGER,
    IF_SMALLER,
    NormalTable,
    StateTable,
    TimeTable,
)
from blockdb._grpc_client.blockdb import table as real_table
from blockdb._table import table as normal_module
from blockdb._block_table import block_table as block_module
from blockdb._time_table import time_table as time_module


# ---------- get / get_many ----------

@pytest.mark.parametrize("build,method,attr", [
    (lambda: NormalTable("db.n"), "get", "get_row"),
    (lambda: EventTable("db.e", "0xb"), "get", "get_event"),
    (lambda: StateTable("db.s", "0xb"), "get", "get_state"),
])
def test_single_get_delegates(monkeypatch, build, method, attr):
    module = {"get_row": normal_module, "get_event": block_module, "get_state": block_module}[attr]
    seen = {}
    monkeypatch.setattr(module._client, attr,
                        lambda *args: seen.update(args=args) or {"id": "x"})

    assert getattr(build(), method)("x") == {"id": "x"}
    assert seen["args"][1] == "x"


def test_normal_get_many_delegates(monkeypatch):
    seen = {}
    monkeypatch.setattr(normal_module._client, "batch_get_rows",
                        lambda name, ids: seen.update(name=name, ids=ids) or [{"id": "a"}, None])

    assert NormalTable("db.n").get_many(["a", "b"]) == [{"id": "a"}, None]
    assert seen == {"name": "db.n", "ids": ["a", "b"]}


# The anchor lives on the table, so a read never repeats it.
def test_block_tables_pass_their_anchor(monkeypatch):
    seen = {}
    monkeypatch.setattr(block_module._client, "batch_get_events",
                        lambda name, ids, block: seen.update(kind="event", block=block) or [None])
    monkeypatch.setattr(block_module._client, "batch_get_states",
                        lambda name, ids, block: seen.update(kind="state", block=block) or [None])

    EventTable("db.e", "0xblock").get_many(["a"])
    assert seen == {"kind": "event", "block": "0xblock"}

    StateTable("db.s").get_many(["a"])
    assert seen == {"kind": "state", "block": None}


def test_time_table_normalizes_its_anchor(monkeypatch):
    seen = {}
    monkeypatch.setattr(time_module._client, "batch_get_values",
                        lambda name, ids, time_at: seen.update(time_at=time_at, ids=ids) or [None])

    TimeTable("db.t", "2026-05-18 17:04:35").get_many([1, 2])
    assert seen["time_at"] == "2026-05-18T17:04:35Z"
    assert seen["ids"] == ["1", "2"], "row ids go over the wire as strings"


# ---------- what goes on the wire ----------

def test_reads_send_a_bare_block_id(monkeypatch):
    """The anchor travels as `block_id`; the Block message it replaced is not sent."""
    from blockdb._grpc_client.proto._generated import block_pb2

    sent = {}

    class _Stub:
        def GetState(self, req):
            sent["req"] = req
            raise _Stop()

        def BatchGetStates(self, req):
            sent["req"] = req
            raise _Stop()

    class _Stop(Exception):
        pass

    monkeypatch.setattr(real_table.connection, "get_stub", lambda kind, stub: _Stub())

    for call in (lambda: real_table.get_state("db.s", "a", "0xblock"),
                 lambda: real_table.batch_get_states("db.s", ["a"], "0xblock")):
        sent.clear()
        try:
            call()
        except _Stop:
            pass
        req = sent["req"]
        assert req.block_id == "0xblock"
        assert not req.HasField("current_block") if hasattr(req, "current_block") else True

    assert block_pb2.BatchGetStatesRequest.DESCRIPTOR.fields_by_name.get("current_block") is None


def test_no_anchor_sends_an_empty_block_id(monkeypatch):
    """`StateTable(id)` with no block reads the latest, which is an empty block_id."""
    sent = {}

    class _Stop(Exception):
        pass

    class _Stub:
        def GetState(self, req):
            sent["req"] = req
            raise _Stop()

    monkeypatch.setattr(real_table.connection, "get_stub", lambda kind, stub: _Stub())
    try:
        real_table.get_state("db.s", "a", None)
    except _Stop:
        pass
    assert sent["req"].block_id == ""


def test_a_block_object_contributes_only_its_id():
    from blockdb import WorldStateReadyEvent

    assert real_table._block_id(WorldStateReadyEvent(block_id="0xb", block_height=7, block_timestamp="t")) == "0xb"
    assert real_table._block_id("0xb") == "0xb"
    assert real_table._block_id(None) == ""


# ---------- alignment ----------

class _Resp:
    def __init__(self, rows, found):
        self.result = rows
        self.found = found


def test_align_puts_none_where_an_id_had_no_row(monkeypatch):
    monkeypatch.setattr(real_table._serde, "resultset_to_rows", lambda rs: rs)

    aligned = real_table._align(_Resp([{"id": "a"}, {"id": "c"}], [True, False, True]), 3)
    assert aligned == [{"id": "a"}, None, {"id": "c"}]


def test_align_rejects_a_server_that_reports_no_alignment(monkeypatch):
    monkeypatch.setattr(real_table._serde, "resultset_to_rows", lambda rs: rs)

    with pytest.raises(RuntimeError, match="too old"):
        real_table._align(_Resp([{"id": "a"}], []), 2)


# ---------- writes ----------

def test_normal_write_returns_true_and_forwards_condition(monkeypatch):
    seen = {}
    monkeypatch.setattr(normal_module._client, "upsert_rows",
                        lambda name, rows, condition: seen.update(condition=condition) or "job-1")

    assert NormalTable("db.n").write([{"id": "a"}], condition=("v", IF_LARGER)) is True
    assert seen["condition"] == ("v", "if_larger")


def test_block_write_sends_only_the_block_id(monkeypatch):
    seen = {}
    monkeypatch.setattr(block_module._client, "upsert_block",
                        lambda name, block, rows: seen.update(block=block) or "job-2")

    assert EventTable("db.e").write([{"id": "a"}], "0xblock") is True
    assert seen["block"] == "0xblock"


def test_block_batch_write_takes_a_bundle_id(monkeypatch):
    seen = {}
    monkeypatch.setattr(block_module._client, "batch_upsert_block_bundle",
                        lambda name, bundle, rows: seen.update(bundle=bundle) or "job-3")

    assert StateTable("db.s").batch_write([dict(_BLOCK_FIELDS, id="a")], 7) is True
    assert seen["bundle"] == 7


_BLOCK_FIELDS = {"block_id": "0x" + "ab" * 32, "block_height": 6001,
                 "block_timestamp": "2026-01-01T00:00:00Z"}


@pytest.mark.parametrize("column", ["block_id", "block_height", "block_timestamp"])
def test_block_batch_write_rejects_a_row_without_a_block_column(monkeypatch, column):
    calls = []
    monkeypatch.setattr(block_module._client, "batch_upsert_block_bundle",
                        lambda *a: calls.append(a) or "job")
    row = dict(_BLOCK_FIELDS, id="b")
    del row[column]

    with pytest.raises(ValueError, match=rf"row 1 is missing \['{column}'\]"):
        StateTable("db.s").batch_write([dict(_BLOCK_FIELDS, id="a"), row], 7)
    assert calls == []  # rejected before anything is uploaded


def test_block_batch_write_rejects_a_null_block_column(monkeypatch):
    monkeypatch.setattr(block_module._client, "batch_upsert_block_bundle", lambda *a: "job")

    with pytest.raises(ValueError, match="block_height"):
        EventTable("db.e").batch_write([dict(_BLOCK_FIELDS, id="a", block_height=None)], 7)


def test_block_batch_write_accepts_a_generator(monkeypatch):
    seen = {}
    monkeypatch.setattr(block_module._client, "batch_upsert_block_bundle",
                        lambda name, bundle, rows: seen.update(rows=rows) or "job")

    assert EventTable("db.e").batch_write((dict(_BLOCK_FIELDS, id=i) for i in "ab"), 7) is True
    assert [r["id"] for r in seen["rows"]] == ["a", "b"]


def test_time_write_takes_rows_first(monkeypatch):
    seen = {}
    monkeypatch.setattr(time_module._client, "upsert_time_rows",
                        lambda name, time_at, rows: seen.update(time_at=time_at, rows=rows) or "job-4")

    assert TimeTable("db.t").write([{"id": "a", "value": 1}], "2026-05-18 17:04:35") is True
    assert seen["time_at"] == "2026-05-18T17:04:35Z"


def test_delete_returns_true(monkeypatch):
    monkeypatch.setattr(normal_module._client, "delete_rows", lambda name, ids: "job-5")
    assert NormalTable("db.n").delete(["a"]) is True


# ---------- condition constants ----------

def test_condition_rejects_a_mode_that_is_not_a_constant():
    with pytest.raises(ValueError, match="IF_SMALLER"):
        NormalTable("db.n").write([{"id": "a"}], condition=("v", "if_bigger"))


def test_condition_rejects_the_primary_key():
    with pytest.raises(ValueError, match="primary key"):
        NormalTable("db.n").write([{"id": "a"}], condition=("id", IF_SMALLER))


def test_condition_rejects_a_bare_string():
    with pytest.raises(TypeError, match="IF_SMALLER"):
        NormalTable("db.n").write([{"id": "a"}], condition="if_smaller")


# ---------- uniform batch columns ----------

def test_batch_write_rejects_rows_with_different_columns(monkeypatch):
    monkeypatch.setattr(normal_module._client, "batch_upsert_rows", lambda *a, **k: "job-6")

    with pytest.raises(ValueError, match="same columns"):
        NormalTable("db.n").batch_write([{"id": "a", "v": 1}, {"id": "b"}])


def test_batch_write_accepts_rows_with_the_same_columns(monkeypatch):
    seen = {}
    monkeypatch.setattr(normal_module._client, "batch_upsert_rows",
                        lambda name, rows, condition: seen.update(rows=rows) or "job-7")

    assert NormalTable("db.n").batch_write([{"id": "a", "v": 1}, {"id": "b", "v": 2}]) is True
    assert len(seen["rows"]) == 2


def test_batch_write_materializes_a_generator(monkeypatch):
    seen = {}
    monkeypatch.setattr(normal_module._client, "batch_upsert_rows",
                        lambda name, rows, condition: seen.update(rows=rows) or "job-8")

    NormalTable("db.n").batch_write({"id": str(i), "v": i} for i in range(3))
    assert seen["rows"] == [{"id": "0", "v": 0}, {"id": "1", "v": 1}, {"id": "2", "v": 2}]


# ---------- what phase 1 and 2 deliberately leave alone ----------

def test_block_tables_keep_get_block_rows_and_consensus_height(monkeypatch):
    monkeypatch.setattr(block_module._client, "get_block_rows", lambda name, block: [{"id": "a"}])
    monkeypatch.setattr(block_module._client, "get_consensus_height", lambda name: 42)

    assert EventTable("db.e").get_block_rows("0xb") == [{"id": "a"}]
    assert StateTable("db.s").get_consensus_height() == 42


def test_the_write_side_no_longer_offers_sync_or_job_cancellation():
    for table in (NormalTable("n"), EventTable("e"), StateTable("s"), TimeTable("t")):
        assert not hasattr(table, "cancel_batch_write_job")
    with pytest.raises(TypeError):
        NormalTable("n").write([{"id": "a"}], sync=True)


def test_only_the_normal_table_can_delete():
    """Phase 2 gives delete to NormalTable alone; the other three do not support it."""
    assert hasattr(NormalTable("n"), "delete")
    for table in (EventTable("e"), StateTable("s"), TimeTable("t")):
        assert not hasattr(table, "delete")


# A time-table backfill is sized at a million points, so the rows must reach the
# encoder as a stream rather than being collected first.
def test_time_batch_write_streams_its_rows(monkeypatch):
    seen = {}
    monkeypatch.setattr(time_module._client, "batch_upsert_time_rows",
                        lambda name, rows: seen.update(rows=rows) or "job-9")

    TimeTable("db.t").batch_write(({"id": str(i), "time_at": "2026-01-01T00:00:00Z", "value": i}
                                   for i in range(3)))
    assert not isinstance(seen["rows"], list), "the generator was materialised before sending"


def test_time_table_single_get_uses_its_anchor(monkeypatch):
    seen = {}
    monkeypatch.setattr(time_module._client, "get_value",
                        lambda name, row_id, time_at: seen.update(row_id=row_id, time_at=time_at))

    TimeTable("db.t", "2026-05-18 17:04:35").get(7)
    assert seen == {"row_id": "7", "time_at": "2026-05-18T17:04:35Z"}
