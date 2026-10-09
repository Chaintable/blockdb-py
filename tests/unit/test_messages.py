"""Messages for mistakes the SDK catches itself: they say where, and what to pass instead."""
import datetime
import decimal

import common_pb2
import pytest

from blockdb import EventTable, NormalTable
from blockdb._grpc_client.blockdb import _serde, batch
from blockdb._time_str import to_rfc3339


class FakeNumpyInt:
    """Stands in for numpy.int64 (what a pandas column hands out) without needing numpy."""
    __module__ = "numpy"

    def __float__(self):
        return 3.0


FakeNumpyInt.__name__ = "int64"


class _Repeated(list):
    def add(self):
        row = common_pb2.WriteRow()
        self.append(row)
        return row


def add_writerows(rows):
    _serde.add_writerows(_Repeated(), rows)


# ---------- a value of a type that cannot be written ----------

@pytest.mark.parametrize("value, expected", [
    (datetime.datetime(2026, 10, 9, 7, 0), "datetime.datetime values cannot be written; "
                                          "pass an RFC3339 string instead, such as '2026-10-09T07:00:00Z'"),
    (datetime.date(2026, 10, 9), "datetime.date values cannot be written; pass a 'YYYY-MM-DD' "
                                 "string instead"),
    (FakeNumpyInt(), "numpy.int64 values cannot be written; convert it to a plain Python value "
                     "first with v.item()"),
    (decimal.Decimal("1.5"), "decimal.Decimal values cannot be written; convert it with float(v)"),
    ((1, 2), "tuple values cannot be written; pass a list instead"),
    (object(), "object values cannot be written; supported types are None, bool, int, float, "
               "str, bytes, list and dict"),
])
def test_write_says_which_row_and_column(value, expected):
    rows = [{"id": "a", "x": 1}, {"id": "b", "x": value}]

    with pytest.raises(TypeError) as info:
        add_writerows(rows)

    assert str(info.value).startswith("row 1, column 'x': " + expected)


def test_batch_write_encoding_says_which_row_and_column():
    rows = [{"id": "a", "ts": "2026-10-09T07:00:00Z"}] * 3 + [
        {"id": "b", "ts": datetime.datetime(2026, 10, 9)}]

    with pytest.raises(TypeError, match=r"^row 3, column 'ts': datetime.datetime values cannot be written"):
        batch.encode_rows(rows)


def test_time_batch_write_says_which_row_and_column():
    rows = [{"id": "a", "time_at": "2026-10-09T07:00:00Z", "value": 1.0},
            {"id": "b", "time_at": "2026-10-09T07:00:00Z", "value": FakeNumpyInt()}]

    with pytest.raises(TypeError, match=r"^row 1, column 'value': numpy.int64 values cannot be written"):
        batch.encode_time_rows(batch._time_rows(rows))


def test_a_lone_id_has_no_row_or_column():
    with pytest.raises(TypeError, match=r"^numpy.int64 values cannot be written; convert"):
        _serde.py_to_value(FakeNumpyInt())


# ---------- the rest ----------

def test_batch_write_over_the_upload_limit(monkeypatch):
    monkeypatch.setattr(batch, "_MAX_OBJECT_BYTES", 10)

    with pytest.raises(ValueError, match=r"over the 0 GB one batch_write\(\) can upload; split "
                                         r"them over several batch_write\(\) calls"):
        batch.encode_rows([{"id": "a" * 100}])


def test_unrecognised_time_lists_what_is_accepted():
    with pytest.raises(ValueError) as info:
        to_rfc3339("09/10/2026")

    assert str(info.value).startswith("unrecognized time_at format: '09/10/2026'; expected "
                                      "'YYYY-MM-DD HH:MM[:SS[.ffffff]]'")
    to_rfc3339("2026-10-09T07:00:00Z")  # the example given must itself be accepted
    to_rfc3339("2026-10-09 07:00:00+08:00")


@pytest.mark.parametrize("table, expected", [
    (NormalTable("t"), "NormalTable.meta is not exposed to users; use "
                       "blockdb._grpc_client.blockdb.get_table(name) instead."),
    (EventTable("t"), "EventTable / StateTable.meta is not exposed to users; use "
                      "blockdb._grpc_client.blockdb.get_block_table(name) instead."),
])
def test_meta_points_at_the_internal_call(table, expected):
    with pytest.raises(NotImplementedError) as info:
        table.meta

    assert str(info.value) == expected
