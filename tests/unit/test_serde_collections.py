"""py_to_value ↔ restore_value 对 LIST/DICT/JSON 的往返单测。

list/dict 写入时 json.dumps 成字符串落到 string_value，读回时按列的 logical_type
（LIST/DICT/JSON）json.loads 还原成原始 list/dict。纯函数，不碰网络。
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
    """写编码 → 取出 string_value → 按 logical_type 读还原。"""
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
    # ensure_ascii=False —— 中文不被转义，往返不丢
    v = {"name": "委托调用", "path": ["合约"]}
    assert _roundtrip(v, "DICT") == v


def test_list_encoded_as_string_value():
    # 回归：list 以前会抛 TypeError: unsupported Value type: list
    val = py_to_value([1, 2, 3])
    assert val.WhichOneof("kind") == "string_value"
    assert val.string_value == "[1, 2, 3]"


def test_rows_to_writerows_with_list_field():
    # 端到端：upsert 路径里 list 字段不再炸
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
