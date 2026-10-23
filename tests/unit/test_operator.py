"""The operator plan builder.

Checks the JSON shape the SDK produces; interpreting it is the backend's job.
"""

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from blockdb import C, Column
from blockdb.operator import dedup, filter as op_filter


def test_filter_then_dedup_matches_example():
    op = (
        op_filter(
            (Column("value") > 0)
            & ((Column("name") == "Transfer") | (Column("name") == "Deposit"))
        )
        .dedup(Column("tx_id"), Column("from_addr"))
    )

    out = op.to_dict()
    rels = out["relations"]
    assert len(rels) == 3, rels

    # ---- read ----
    read = rels[0]["read"]
    assert read["common"] == {"direct": {}}
    assert read["named_table"] == {"names": ["source_table"]}
    schema = read["base_schema"]["names"]
    assert set(schema) == {"value", "name", "tx_id", "from_addr"}, schema
    # first-seen order = value, name from the filter, then tx_id, from_addr from the dedup
    assert schema == ["value", "name", "tx_id", "from_addr"], schema

    idx = {n: i for i, n in enumerate(schema)}

    # ---- filter ----
    f = rels[1]["filter"]
    assert f["common"] == {"direct": {}}
    assert f["input"] == {"relation_id": 0}
    cond = f["condition"]["scalar_function"]
    assert cond["function_reference"] == "and"

    gt_node = cond["arguments"][0]["scalar_function"]
    assert gt_node["function_reference"] == "gt"
    assert gt_node["arguments"][0]["selection"]["direct_reference"]["struct_field"] == {
        "field": idx["value"]
    }
    assert gt_node["arguments"][1] == {"literal": {"i32": 0}}

    or_node = cond["arguments"][1]["scalar_function"]
    assert or_node["function_reference"] == "or"
    eq_t = or_node["arguments"][0]["scalar_function"]
    eq_d = or_node["arguments"][1]["scalar_function"]
    assert eq_t["function_reference"] == "equal"
    assert eq_t["arguments"][0]["selection"]["direct_reference"]["struct_field"] == {
        "field": idx["name"]
    }
    assert eq_t["arguments"][1] == {"literal": {"string": "Transfer"}}
    assert eq_d["arguments"][1] == {"literal": {"string": "Deposit"}}

    # ---- dedup ----
    d = rels[2]["deduplicate"]
    assert d["common"] == {"direct": {}}
    assert d["input"] == {"relation_id": 1}
    keys_fields = [
        k["selection"]["direct_reference"]["struct_field"]["field"] for k in d["keys"]
    ]
    assert keys_fields == [idx["tx_id"], idx["from_addr"]]


def test_to_json_round_trips():
    op = op_filter(Column("v") > 1).dedup("k")
    parsed = json.loads(op.to_json())
    assert parsed == op.to_dict()


def test_dedup_only_pipeline():
    op = dedup(Column("a"), "b")
    rels = op.to_dict()["relations"]
    assert len(rels) == 2
    assert rels[0]["read"]["base_schema"]["names"] == ["a", "b"]
    assert rels[1]["deduplicate"]["input"] == {"relation_id": 0}


def test_in_unfolds_to_or_chain():
    op = op_filter(Column("name").in_(["A", "B", "C"]))
    cond = op.to_dict()["relations"][1]["filter"]["condition"]
    # ((A or B) or C)
    outer = cond["scalar_function"]
    assert outer["function_reference"] == "or"
    assert outer["arguments"][1]["scalar_function"]["arguments"][1] == {
        "literal": {"string": "C"}
    }


def test_not_and_literal_types():
    op = op_filter(~(Column("flag") == True))  # noqa: E712
    cond = op.to_dict()["relations"][1]["filter"]["condition"]
    assert cond["scalar_function"]["function_reference"] == "not"
    inner = cond["scalar_function"]["arguments"][0]["scalar_function"]
    assert inner["function_reference"] == "equal"
    assert inner["arguments"][1] == {"literal": {"boolean": True}}


def test_float_literal():
    op = op_filter(Column("v") >= 1.5)
    cond = op.to_dict()["relations"][1]["filter"]["condition"]
    assert cond["scalar_function"]["arguments"][1] == {"literal": {"fp64": 1.5}}
    assert cond["scalar_function"]["function_reference"] == "gte"


def test_repeated_column_index_stable():
    op = op_filter((Column("x") > 0) & (Column("x") < 10))
    schema = op.to_dict()["relations"][0]["read"]["base_schema"]["names"]
    assert schema == ["x"]


def test_chain_returns_a_new_plan_each_step():
    """Every step returns a new plan, so two branches built off one shared prefix cannot leak into
    each other."""
    base = op_filter(Column("a") == 1)
    branched = base.dedup("a")
    assert branched is not base
    assert len(base.to_dict()["relations"]) == 2       # read + filter
    assert len(branched.to_dict()["relations"]) == 3   # read + filter + dedup


def _run_all():
    fns = [v for k, v in globals().items() if k.startswith("test_") and callable(v)]
    failed = 0
    for fn in fns:
        try:
            fn()
            print(f"OK  {fn.__name__}")
        except AssertionError as e:
            failed += 1
            print(f"FAIL {fn.__name__}: {e}")
        except Exception as e:  # noqa: BLE001
            failed += 1
            print(f"ERR  {fn.__name__}: {type(e).__name__}: {e}")
    return failed


if __name__ == "__main__":
    sys.exit(_run_all())
