"""py_to_value <-> restore_value round trips for LIST / DICT / JSON columns.

A list / dict is json.dumps'ed into string_value on write and json.loads'ed back on read
according to the column's logical_type. Pure functions, no network.
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pytest  # noqa: E402

from blockdb._grpc_client.blockdb._serde import (  # noqa: E402
    py_to_value,
    value_to_py,
    rows_to_writerows,
)
from blockdb._logical_type import restore_value  # noqa: E402


def _roundtrip(v, logical_type):
    """Encode for writing -> take string_value -> restore by logical_type."""
    val = py_to_value(v)
    assert val.WhichOneof("kind") == "string_value"
    raw = value_to_py(val)
    return restore_value(logical_type, raw)


def test_list_roundtrip():
    v = [{"to_contract_id": "0x0392", "selector": "0x69d84428"}]
    assert _roundtrip(v, "LIST") == v


def test_dict_roundtrip():
    v = {"a": 1, "b": [2, 3], "c": {"d": True}}
    assert _roundtrip(v, "DICT") == v


def test_json_logical_type_roundtrip():
    v = [1, "two", 3.0, None, {"k": "v"}]
    assert _roundtrip(v, "JSON") == v


def test_empty_list_and_dict():
    assert _roundtrip([], "LIST") == []
    assert _roundtrip({}, "DICT") == {}


def test_non_ascii_preserved():
    # ensure_ascii=False: non-ASCII text is not escaped and survives the round trip
    v = {"name": "délégation", "path": ["Grüße"]}
    assert _roundtrip(v, "DICT") == v


def test_list_encoded_as_string_value():
    # a list is written as a JSON string rather than rejected
    val = py_to_value([1, 2, 3])
    assert val.WhichOneof("kind") == "string_value"
    assert val.string_value == "[1, 2, 3]"


def test_rows_to_writerows_with_list_field():
    # end to end: a list field on the upsert path
    rows = [{"id": "a", "path": [{"selector": "0x69d84428"}]}]
    out = rows_to_writerows(rows)
    assert len(out) == 1
    wr = out[0]
    assert restore_value("LIST", wr.fields["path"].string_value) == [
        {"selector": "0x69d84428"}
    ]


def test_unsupported_type_still_raises():
    class Weird:
        pass

    with pytest.raises(TypeError, match="Weird values cannot be written; supported types are"):
        py_to_value(Weird())
