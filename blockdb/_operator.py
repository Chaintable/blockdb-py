"""Operator pipeline — the filter / dedup plan BlockX runs over a source table.

    from blockdb import C
    from blockdb.operator import filter, dedup

    op = filter((C.category == "Transfer") & (C.amount > 100)).dedup("tx_id", "log_index")
    op.to_dict()    # -> {"relations": [...]}
    op.to_json()    # -> str

A chain starts at `filter()` or `dedup()`; there is no class to construct. **Every step returns a
new plan** and leaves the receiver alone, so a shared prefix can safely branch:

    base = filter(C.chain == "op")
    a = base.dedup("tx_id")          # base is unchanged
    b = base.filter(C.amount > 0)    # and so is a

Consecutive filters fold into one `And`, so `filter(A).filter(B)` and `filter(A & B)` produce
byte-identical output -- one filter relation either way, which is also what keeps the server free
to push the predicate down.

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
  the server rewrites it to the trigger table name.
- `base_schema.names` collects the columns the pipeline references, in **first-seen order** (the
  order the selection placeholders appear in the filter scan, then the dedup keys).
- The `struct_field.field` of every selection node is an index into `base_schema.names`.
- Comparison / logical operators use substrait function names: equal / not_equal / lt / lte / gt /
  gte / and / or / not.
- Literals are i32 / i64 / fp64 / string / boolean / binary (hex); a Python int is i32 when it
  fits and i64 beyond that.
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
    raise TypeError(f"expected a column name or C.<name>, got {type(c).__name__}")


class _Operator:
    """A filter / dedup plan. Start one with `filter()` or `dedup()`; never construct it."""

    __slots__ = ("_steps", "_source")

    def __init__(self, source: str = _SOURCE_PLACEHOLDER):
        self._steps = []  # [("filter", _Expr) | ("dedup", [col_name, ...])]
        self._source = source

    def _extend(self, steps) -> "_Operator":
        """A copy carrying `steps`. Chaining never mutates the receiver, so a plan can be reused
        as the shared prefix of several branches."""
        clone = _Operator(self._source)
        clone._steps = steps
        return clone

    def filter(self, expr) -> "_Operator":
        if not isinstance(expr, _Expr):
            raise TypeError(
                f"filter() takes a column expression such as `C.amount > 100`, got "
                f"{type(expr).__name__}")
        steps = list(self._steps)
        if steps and steps[-1][0] == "filter":
            # Fold rather than append: two filter relations in a row would stop the server from
            # pushing the predicate down, and `filter(A).filter(B)` means exactly `filter(A & B)`.
            steps[-1] = ("filter", _BinLogical("And", steps[-1][1], expr))
        else:
            steps.append(("filter", expr))
        return self._extend(steps)

    def dedup(self, *cols) -> "_Operator":
        """Keep one row per distinct combination of these columns."""
        if not cols:
            raise ValueError("dedup() needs at least one column")
        return self._extend(self._steps + [("dedup", [_col_name(c) for c in cols])])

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

        conditions = []
        for kind, payload in self._steps:
            if kind == "filter":
                node = _expr_to_substrait(payload)
                conditions.append(node)
                _walk_record(node)
            else:  # dedup
                conditions.append(None)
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
        for (kind, payload), condition in zip(self._steps, conditions):
            if kind == "filter":
                relations.append(
                    {
                        "filter": {
                            "common": {"direct": {}},
                            "input": {"relation_id": prev_id},
                            "condition": _resolve(condition),
                        }
                    }
                )
            else:  # dedup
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

    def __repr__(self):
        steps = ", ".join(
            f"filter({payload!r})" if kind == "filter" else f"dedup({', '.join(payload)})"
            for kind, payload in self._steps
        )
        return f"<operator {steps or 'empty'}>"


def filter(expr) -> _Operator:
    """Start a plan with a filter step."""
    return _Operator().filter(expr)


def dedup(*cols) -> _Operator:
    """Start a plan with a dedup step (also allowed as the first step)."""
    return _Operator().dedup(*cols)
