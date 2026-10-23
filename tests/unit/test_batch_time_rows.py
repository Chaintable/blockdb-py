"""Time-table batch writes: row validation, payload encoding and strategy choice. All stubbed.

"""

import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pytest  # noqa: E402

from blockdb._grpc_client.blockdb import batch  # noqa: E402

import common_pb2  # noqa: E402


def _decode(payload: bytes):
    """protodelim bytes -> [dict], each WriteRow decoded as {field name: (oneof name, value)}."""
    rows = []
    pos = 0
    while pos < len(payload):
        size = 0
        shift = 0
        while True:
            byte = payload[pos]
            pos += 1
            size |= (byte & 0x7F) << shift
            if not byte & 0x80:
                break
            shift += 7
        row = common_pb2.WriteRow()
        row.ParseFromString(payload[pos:pos + size])
        pos += size
        rows.append({
            name: (value.WhichOneof("kind"), getattr(value, value.WhichOneof("kind")))
            for name, value in row.fields.items()
        })
    return rows


# ---------- _time_rows validation ----------

def test_accepts_the_three_fixed_columns():
    out = list(batch._time_rows([{"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": 1.5}]))
    assert out == [{"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": 1.5}]


def test_extra_column_rejected():
    with pytest.raises(ValueError, match="exactly"):
        list(batch._time_rows([{"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": 1, "x": 2}]))


def test_missing_column_rejected():
    with pytest.raises(ValueError, match="exactly"):
        list(batch._time_rows([{"id": "a", "value": 1}]))


def test_null_column_rejected():
    with pytest.raises(ValueError, match="null"):
        list(batch._time_rows([{"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": None}]))


def test_bool_value_rejected():
    # py_to_value would send a bool as bool_value, which the server's toFloat64 rejects, failing
    # the whole job
    with pytest.raises(TypeError, match="bool"):
        list(batch._time_rows([{"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": True}]))


def test_non_numeric_value_rejected():
    with pytest.raises(ValueError, match="not a number"):
        list(batch._time_rows([{"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": "abc"}]))


def test_numeric_string_value_kept_as_string():
    # the server's toFloat64 accepts numeric strings, so they pass through as given
    out = list(batch._time_rows([{"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": "1.25"}]))
    assert out[0]["value"] == "1.25"


def test_row_index_in_error_message():
    rows = [
        {"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": 1},
        {"id": "b", "time_at": "2026-08-27T10:00:00Z", "value": None},
    ]
    with pytest.raises(ValueError, match="row 1"):
        list(batch._time_rows(rows))


def test_not_a_dict_rejected():
    with pytest.raises(TypeError, match="row 0"):
        list(batch._time_rows([("a", "2026-08-27T10:00:00Z", 1)]))


# ---------- time_at normalisation ----------

def test_time_at_is_not_bucket_aligned():
    # never rounded up to the minute: within one bucket the largest unrounded time_at wins, and
    # rounding would make that arbitrary
    assert batch._time_at("2026-08-27 10:04:35") == "2026-08-27T10:04:35Z"


def test_time_at_accepts_space_form_and_datetime():
    assert batch._time_at("2026-08-27 10:00:00") == "2026-08-27T10:00:00Z"
    assert batch._time_at(dt.datetime(2026, 8, 27, 10, 0, 0)) == "2026-08-27T10:00:00Z"


def test_time_at_converts_to_utc():
    aware = dt.datetime(2026, 8, 27, 18, 0, 0, tzinfo=dt.timezone(dt.timedelta(hours=8)))
    assert batch._time_at(aware) == "2026-08-27T10:00:00Z"
    assert batch._time_at("2026-08-27T18:00:00+08:00") == "2026-08-27T10:00:00Z"


def test_time_at_keeps_subsecond():
    # with several points in one second, sub-second precision is the only tie-breaker; Go's RFC3339
    # parser accepts fractional seconds
    assert batch._time_at("2026-08-27T10:00:00.250000Z") == "2026-08-27T10:00:00.250000Z"


def test_time_at_rejects_garbage():
    with pytest.raises(ValueError, match="time_at"):
        batch._time_at("not-a-time")


# ---------- payload encoding ----------

def test_encoded_payload_shape():
    payload, count = batch.encode_rows(batch._time_rows([
        {"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": 1.5},
        {"id": "b", "time_at": "2026-08-27T10:01:00Z", "value": 2},
    ]))
    assert count == 2
    rows = _decode(payload)
    assert rows[0] == {
        "id": ("string_value", "a"),
        "time_at": ("string_value", "2026-08-27T10:00:00Z"),
        "value": ("double_value", 1.5),
    }
    # time_at must be a string_value: the server accepts nothing else and fails the job otherwise
    assert rows[1]["time_at"][0] == "string_value"
    assert rows[1]["value"] == ("int_value", 2)


# ---------- the three steps ----------

class _FakeStub:
    def __init__(self):
        self.init_req = None
        self.commit_req = None

    def InitWriteJob(self, req):
        self.init_req = req
        return type("R", (), {"job_id": "job-1", "data_url": "https://s3/put", "zstd_data_url": ""})

    def CommitWriteJob(self, req):
        self.commit_req = req
        return type("R", (), {"job_id": "job-1"})


@pytest.fixture
def stub(monkeypatch):
    fake = _FakeStub()
    monkeypatch.setattr(batch, "_stub", lambda: fake)
    return fake


def test_batch_upsert_time_rows_flow(stub, monkeypatch):
    uploaded = {}
    monkeypatch.setattr(batch, "upload", lambda url, payload, table_id="": uploaded.update(url=url, payload=payload))

    job_id = batch.batch_upsert_time_rows("db.t", [
        {"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": 1.5},
    ])

    assert job_id == "job-1"
    assert stub.init_req.table_id == "db.t"
    assert stub.init_req.WhichOneof("strategy") == "time_upsert"
    assert uploaded["url"] == "https://s3/put"
    assert _decode(uploaded["payload"])[0]["id"] == ("string_value", "a")
    assert stub.commit_req.file.row_count == 1
    assert stub.commit_req.job_id == "job-1"


def test_bad_row_raises_before_any_rpc(stub, monkeypatch):
    # validation runs before init, so bad data never leaves an empty prepared job behind
    monkeypatch.setattr(batch, "upload", lambda url, payload, table_id="": None)
    with pytest.raises(ValueError):
        batch.batch_upsert_time_rows("db.t", [{"id": "a", "value": 1}])
    assert stub.init_req is None


def test_other_strategies_still_work(stub, monkeypatch):
    monkeypatch.setattr(batch, "upload", lambda url, payload, table_id="": None)

    batch.batch_upsert_block_bundle("db.b", 7, [{"id": "x", "block_height": 1}])
    assert stub.init_req.WhichOneof("strategy") == "block_overwrite"
    assert stub.init_req.block_overwrite.block_bundle == 7

    batch.batch_upsert_rows("db.n", [{"id": "x"}])
    assert stub.init_req.WhichOneof("strategy") == "normal_upsert"


def test_unknown_strategy_rejected():
    with pytest.raises(ValueError, match="unknown batch write strategy"):
        batch.init_write_job("db.t", "nope")


# ---------- dispatch: debug / mock ----------

def test_debug_mode_logs_instead_of_writing(monkeypatch):
    from blockdb._grpc_client import blockdb as client
    from blockdb._grpc_client import debug as debug_mode

    seen = {}
    monkeypatch.setattr(debug_mode, "is_debug", lambda: True)
    monkeypatch.setattr(client._debug_log, "log_batch_upsert_time_rows",
                        lambda table_id, rows: seen.update(table_id=table_id, rows=list(rows)) or "dbg")

    assert client.batch_upsert_time_rows("db.t", [{"id": "a"}]) == "dbg"
    assert seen["table_id"] == "db.t"


def test_mock_mode_does_not_blow_up(monkeypatch):
    from blockdb._grpc_client import blockdb as client
    from blockdb._grpc_client import mode
    from blockdb._grpc_client.blockdb import table_mock

    monkeypatch.setattr(mode, "is_mock", lambda: True)
    table_mock.reset()
    job_id = client.batch_upsert_time_rows("db.t", [
        {"id": "a", "time_at": "2026-08-27T10:00:00Z", "value": 1.5},
    ])
    assert job_id.startswith("mock-job-")
    assert table_mock.get_row("db.t", "a@2026-08-27T10:00:00Z")["value"] == 1.5


# ---------- the TimeTable facade ----------

def test_time_table_delegates(monkeypatch):
    from blockdb import TimeTable
    from blockdb._time_table import time_table as tt

    seen = {}
    monkeypatch.setattr(tt._client, "batch_upsert_time_rows",
                        lambda name, rows: seen.update(name=name, rows=rows) or "job-9")

    table = TimeTable("db.t")
    assert table.batch_write([{"id": "a", "time_at": "2026-01-01T00:00:00Z", "value": 1}]) is True
    assert seen["name"] == "db.t"
