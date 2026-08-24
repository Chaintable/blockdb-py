"""Operator pipeline — chainable filter / deduplicate, serializes to Substrait-style JSON.

Usage (this only builds the AST; the blockx side does not consume it yet, so the two are not
integrated):

    from blockdb import Column
    from blockdb._operator import filter

    op = (
        filter(
            (Column('value') > 0) &
            ((Column('name') == 'Transfer') | (Column('name') == 'Deposit'))
        )
        .deduplicate(Column('tx_id'), Column('from_addr'))
    )
    op.to_dict()    # -> {"relations": [...]}
    op.to_json()    # -> str

Output format (the substrait subset agreed with the team lead, covering only read / filter /
deduplicate):

    {
      "relations": [
        {"read": {"common":{"direct":{}},
                  "base_schema":{"names":[...]},
                  "named_table":{"names":["source_table"]}}},
        {"filter": {"common":{"direct":{}},
                    "input":{"relation_id": <prev>},
                    "condition": <scalar_function tree>}},
        {"deduplicate": {"common":{"direct":{}},
                         "input":{"relation_id": <prev>},
                         "keys":[<selection>, ...]}}
      ]
    }

Conventions:
- `named_table.names = ["source_table"]` is a placeholder; when blockx binds a concrete source
  the server rewrites it to the trigger table name (or a `read(table)` entry point may be exposed
  later so users can name it explicitly).
- `base_schema.names` collects the columns the pipeline references, in **first-seen order** (the
  order the selection placeholders appear in the filter scan, then the deduplicate keys).
- The `struct_field.field` of every selection node is an index into `base_schema.names`.
- Comparison / logical operators use substrait function names: equal / not_equal / lt / lte / gt /
  gte / and / or / not.
- Literals are i64 / fp64 / string / boolean / binary (hex); a Python int is always i64.

Implementation notes:
- `_Expr / _Cmp / _BinLogical / _Not / _In` from `blockdb._column` are reused instead of building
  a second expression hierarchy (the Column overloads already produce the full AST).
- During construction a selection is a `{"_col_name": name}` placeholder; `to_dict()` scans once
  to collect the column names and rewrites them into `{"field": idx}`, so users do not have to
  declare a schema while building.
"""

import json

from blockdb._column import Column, _BinLogical, _Cmp, _Expr, _In, _Not


_CMP_FN_REF = {
    "eq": "equal",
    "ne": "not_equal",
    "lt": "lt",
    "le": "lte",
    "gt": "gt",
    "ge": "gte",
}

_LOGICAL_FN_REF = {
    "And": "and",
    "Or": "or",
}

_SOURCE_PLACEHOLDER = "source_table"


_I32_MIN = -(1 << 31)
_I32_MAX = (1 << 31) - 1


def _literal_substrait(v) -> dict:
    if isinstance(v, bool):
        return {"literal": {"boolean": v}}
    if isinstance(v, int):
        # i32 by default (matching the interpreter examples blockx published); i64 beyond 32 bits
        if _I32_MIN <= v <= _I32_MAX:
            return {"literal": {"i32": v}}
        return {"literal": {"i64": v}}
    if isinstance(v, float):
        return {"literal": {"fp64": v}}
    if isinstance(v, str):
        return {"literal": {"string": v}}
    if isinstance(v, (bytes, bytearray)):
        return {"literal": {"binary": bytes(v).hex()}}
    if v is None:
        return {"literal": {"null": True}}
    return {"literal": {"string": str(v)}}


def _selection_placeholder(col_name: str) -> dict:
    return {"selection": {"direct_reference": {"struct_field": {"_col_name": col_name}}}}


def _expr_to_substrait(expr) -> dict:
    if isinstance(expr, _Cmp):
        return {
            "scalar_function": {
                "function_reference": _CMP_FN_REF[expr.op_short],
                "arguments": [
                    _selection_placeholder(expr.col_name),
                    _literal_substrait(expr.value),
                ],
            }
        }
    if isinstance(expr, _BinLogical):
        return {
            "scalar_function": {
                "function_reference": _LOGICAL_FN_REF[expr.op_type],
                "arguments": [
                    _expr_to_substrait(expr.left),
                    _expr_to_substrait(expr.right),
                ],
            }
        }
    if isinstance(expr, _Not):
        return {
            "scalar_function": {
                "function_reference": "not",
                "arguments": [_expr_to_substrait(expr.child)],
            }
        }
    if isinstance(expr, _In):
        # substrait has no native in, so it is expanded into a chain of equal + or (folded for 2+ values)
        if not expr.values:
            return {"literal": {"boolean": False}}
        eqs = [
            {
                "scalar_function": {
                    "function_reference": "equal",
                    "arguments": [
                        _selection_placeholder(expr.col_name),
                        _literal_substrait(v),
                    ],
                }
            }
            for v in expr.values
        ]
        node = eqs[0]
        for nxt in eqs[1:]:
            node = {
                "scalar_function": {
                    "function_reference": "or",
                    "arguments": [node, nxt],
                }
            }
        return node
    raise TypeError(f"unsupported expression node: {type(expr).__name__}")


def _col_name(c) -> str:
    if isinstance(c, Column):
        return c.name
    if isinstance(c, str):
        return c
    raise TypeError(f"expected Column or str, got {type(c).__name__}")


class Operator:
    """Chainable operator pipeline. Built as `Operator().filter(...).deduplicate(...)`.

    Note: cascaded filters are not supported -- chaining `.filter(A).filter(B)` would produce
    several filter operators and can block predicate pushdown, so it raises. Combine them into
    one: `.filter(A & B)`.
    """

    def __init__(self, source: str = _SOURCE_PLACEHOLDER):
        self._steps = []  # [("filter", expr_node) | ("deduplicate", [col_name, ...])]
        self._source = source

    def filter(self, expr) -> "Operator":
        if not isinstance(expr, _Expr):
            raise TypeError(
                f"filter() expects a Column expression, got {type(expr).__name__}"
            )
        if self._steps and self._steps[-1][0] == "filter":
            raise ValueError(
                "cascaded .filter() is not allowed: chaining "
                ".filter(A).filter(B) creates multiple filter operators and can "
                "block predicate pushdown. Combine the conditions into a single "
                "filter with `&`, e.g. .filter(A & B)."
            )
        self._steps.append(("filter", _expr_to_substrait(expr)))
        return self

    def deduplicate(self, *cols) -> "Operator":
        if not cols:
            raise ValueError("deduplicate() requires at least one column")
        self._steps.append(("deduplicate", [_col_name(c) for c in cols]))
        return self

    def to_dict(self) -> dict:
        # 1) collect every referenced column (in first-seen order)
        order = []
        index = {}

        def _record(name: str) -> None:
            if name not in index:
                index[name] = len(order)
                order.append(name)

        def _walk_record(node) -> None:
            if isinstance(node, list):
                for x in node:
                    _walk_record(x)
                return
            if not isinstance(node, dict):
                return
            sel = node.get("selection")
            if sel is not None:
                name = sel["direct_reference"]["struct_field"].get("_col_name")
                if name is not None:
                    _record(name)
                return
            sf = node.get("scalar_function")
            if sf is not None:
                _walk_record(sf.get("arguments", []))

        for kind, payload in self._steps:
            if kind == "filter":
                _walk_record(payload)
            else:  # deduplicate
                for k in payload:
                    _record(k)

        # 2) clone and rewrite the selection placeholders into field indices
        def _resolve(node):
            if isinstance(node, list):
                return [_resolve(x) for x in node]
            if not isinstance(node, dict):
                return node
            if "selection" in node:
                name = node["selection"]["direct_reference"]["struct_field"]["_col_name"]
                return {
                    "selection": {
                        "direct_reference": {"struct_field": {"field": index[name]}}
                    }
                }
            return {k: _resolve(v) for k, v in node.items()}

        relations = [
            {
                "read": {
                    "common": {"direct": {}},
                    "base_schema": {"names": list(order)},
                    "named_table": {"names": [self._source]},
                }
            }
        ]
        prev_id = 0
        for kind, payload in self._steps:
            if kind == "filter":
                relations.append(
                    {
                        "filter": {
                            "common": {"direct": {}},
                            "input": {"relation_id": prev_id},
                            "condition": _resolve(payload),
                        }
                    }
                )
            else:  # deduplicate
                relations.append(
                    {
                        "deduplicate": {
                            "common": {"direct": {}},
                            "input": {"relation_id": prev_id},
                            "keys": [
                                {
                                    "selection": {
                                        "direct_reference": {
                                            "struct_field": {"field": index[k]}
                                        }
                                    }
                                }
                                for k in payload
                            ],
                        }
                    }
                )
            prev_id += 1

        return {"relations": relations}

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)


def filter(expr) -> Operator:
    """Start a new operator chain with a filter step."""
    return Operator().filter(expr)


def deduplicate(*cols) -> Operator:
    """Start a new operator chain with a deduplicate step (also allowed as the first step)."""
    return Operator().deduplicate(*cols)
