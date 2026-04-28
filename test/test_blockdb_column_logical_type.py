"""Phase 4 tests — Column / filter / LogicalType."""

import datetime
import json
import sys
import os
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from blockdb.column import Column, filter as col_filter  # noqa: E402
from blockdb.logical_type import LogicalType, restore_value  # noqa: E402


class ColumnExpressions(unittest.TestCase):

    def test_eq_catalyst_shape(self):
        d = json.loads(col_filter(Column("block_number") == 12345678))
        self.assertEqual(d["type"], "EqualTo")
        self.assertEqual(d["left"], {"type": "Attribute", "name": "block_number"})
        self.assertEqual(d["right"], {"type": "Literal", "value": 12345678, "dataType": "int"})

    def test_string_literal_dataType(self):
        d = json.loads(col_filter(Column("token_address") == "0xA0b869"))
        self.assertEqual(d["right"]["dataType"], "string")
        self.assertEqual(d["right"]["value"], "0xA0b869")

    def test_all_comparisons(self):
        cases = [
            ("EqualTo", Column("a") == 1),
            ("NotEqualTo", Column("a") != 1),
            ("LessThan", Column("a") < 1),
            ("LessThanOrEqual", Column("a") <= 1),
            ("GreaterThan", Column("a") > 1),
            ("GreaterThanOrEqual", Column("a") >= 1),
        ]
        for expected_type, expr in cases:
            d = json.loads(col_filter(expr))
            self.assertEqual(d["type"], expected_type)

    def test_dataType_inference(self):
        cases = [
            (1, "int", 1),
            (1.5, "double", 1.5),
            ("s", "string", "s"),
            (True, "boolean", True),
            (b"\xde\xad", "binary", "dead"),  # bytes → hex string for JSON
            (None, "null", None),
        ]
        for value, expected_dt, expected_serialized in cases:
            d = json.loads(col_filter(Column("c") == value))
            self.assertEqual(d["right"]["dataType"], expected_dt, f"value={value!r}")
            self.assertEqual(d["right"]["value"], expected_serialized, f"value={value!r}")

    def test_and_combinator(self):
        expr = (Column("block_number") == 12345678) & (Column("token_address") == "0xA0b869")
        d = json.loads(col_filter(expr))
        self.assertEqual(d["type"], "And")
        self.assertEqual(d["left"]["type"], "EqualTo")
        self.assertEqual(d["left"]["left"]["name"], "block_number")
        self.assertEqual(d["right"]["type"], "EqualTo")
        self.assertEqual(d["right"]["left"]["name"], "token_address")

    def test_or_combinator(self):
        d = json.loads(col_filter((Column("a") == 1) | (Column("b") == 2)))
        self.assertEqual(d["type"], "Or")

    def test_not_combinator(self):
        d = json.loads(col_filter(~(Column("active") == True)))
        self.assertEqual(d["type"], "Not")
        self.assertEqual(d["child"]["type"], "EqualTo")

    def test_in_(self):
        d = json.loads(col_filter(Column("status").in_(["a", "b", "c"])))
        self.assertEqual(d["type"], "In")
        self.assertEqual(d["value"], {"type": "Attribute", "name": "status"})
        self.assertEqual(d["list"], [
            {"type": "Literal", "value": "a", "dataType": "string"},
            {"type": "Literal", "value": "b", "dataType": "string"},
            {"type": "Literal", "value": "c", "dataType": "string"},
        ])

    def test_nested_and_or(self):
        # (a == 1 AND b == 2) OR (c == 3)
        expr = ((Column("a") == 1) & (Column("b") == 2)) | (Column("c") == 3)
        d = json.loads(col_filter(expr))
        self.assertEqual(d["type"], "Or")
        self.assertEqual(d["left"]["type"], "And")
        self.assertEqual(d["right"]["type"], "EqualTo")

    def test_filter_passthrough_string(self):
        raw = '{"type": "EqualTo", "left": {...}, "right": {...}}'
        self.assertEqual(col_filter(raw), raw)

    def test_filter_bad_type_raises(self):
        with self.assertRaises(TypeError):
            col_filter(42)


class LogicalTypeEnum(unittest.TestCase):

    def test_all_types_present(self):
        expected = [
            "STRING", "HASH", "ADDRESS", "TOKENID", "TXID", "BLOCKID",
            "BLOCKHEIGHT", "CHAINID", "TEXT", "INT", "UINT256", "FLOAT",
            "BOOLEAN", "DATE", "TIMESTAMP", "LIST", "DICT", "OBJECT",
            "DATASET", "LOGO", "JSON",
        ]
        names = {lt.value for lt in LogicalType}
        for e in expected:
            self.assertIn(e, names, f"Missing LogicalType.{e}")

    def test_string_types_return_str(self):
        for lt in ["STRING", "HASH", "ADDRESS", "TOKENID", "TXID", "BLOCKID"]:
            self.assertIsInstance(restore_value(lt, "abc"), str)

    def test_int_types_return_int(self):
        self.assertIsInstance(restore_value("BLOCKHEIGHT", 100), int)
        self.assertIsInstance(restore_value("INT", 42), int)

    def test_float_returns_float(self):
        self.assertIsInstance(restore_value("FLOAT", 3.14), float)

    def test_boolean_returns_bool(self):
        self.assertTrue(restore_value("BOOLEAN", True))
        self.assertFalse(restore_value("BOOLEAN", False))

    def test_date_from_string(self):
        result = restore_value("DATE", "2024-01-15")
        self.assertEqual(result, datetime.date(2024, 1, 15))

    def test_timestamp_returns_int(self):
        self.assertEqual(restore_value("TIMESTAMP", 1700000000), 1700000000)

    def test_json_parses_string(self):
        self.assertEqual(restore_value("JSON", '{"key": "value"}'), {"key": "value"})

    def test_list_parses_string(self):
        self.assertEqual(restore_value("LIST", '[1, 2, 3]'), [1, 2, 3])

    def test_unknown_type_passes_through(self):
        self.assertEqual(restore_value("UNKNOWN_TYPE_XYZ", 42), 42)

    def test_none_value_returns_none(self):
        self.assertIsNone(restore_value("STRING", None))
        self.assertIsNone(restore_value("INT", None))

    def test_case_insensitive(self):
        self.assertIsInstance(restore_value("string", "hello"), str)
        self.assertIsInstance(restore_value("blockheight", 5), int)


if __name__ == "__main__":
    unittest.main()
