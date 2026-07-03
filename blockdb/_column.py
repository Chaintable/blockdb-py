"""Column + filter — AST builder, serializes to Spark Catalyst-style condition JSON.

filter(expr) returns the **condition** subtree only; the server wraps it in
`{operator: "Filter", condition: ..., input: <upstream>}` because input is set
server-side from the table being filtered.

AST node shapes:
  Attribute: {type: "Attribute", name: str}
  Literal:   {type: "Literal", value: any, dataType: str}
  Comparison: {type: "EqualTo"|"NotEqualTo"|"LessThan"|"LessThanOrEqual"|
                     "GreaterThan"|"GreaterThanOrEqual",
               left: <Attribute>, right: <Literal>}
  In:        {type: "In", value: <Attribute>, list: [<Literal>, ...]}
  Logical:   {type: "And"|"Or", left: <node>, right: <node>}
             {type: "Not", child: <node>}
"""

import json


def _infer_data_type(v) -> str:
    if isinstance(v, bool):
        return "boolean"
    if isinstance(v, int):
        return "int"
    if isinstance(v, float):
        return "double"
    if isinstance(v, str):
        return "string"
    if isinstance(v, (bytes, bytearray)):
        return "binary"
    if v is None:
        return "null"
    return "string"


def _attr(name: str) -> dict:
    return {"type": "Attribute", "name": name}


def _literal(v) -> dict:
    if isinstance(v, (bytes, bytearray)):
        return {"type": "Literal", "value": bytes(v).hex(), "dataType": "binary"}
    return {"type": "Literal", "value": v, "dataType": _infer_data_type(v)}


_CMP_TYPE = {
    "eq": "EqualTo",
    "ne": "NotEqualTo",
    "lt": "LessThan",
    "le": "LessThanOrEqual",
    "gt": "GreaterThan",
    "ge": "GreaterThanOrEqual",
}


class _Expr:
    def __and__(self, other):
        return _BinLogical("And", self, other)

    def __or__(self, other):
        return _BinLogical("Or", self, other)

    def __invert__(self):
        return _Not(self)

    def to_dict(self) -> dict:
        raise NotImplementedError


class _Cmp(_Expr):
    def __init__(self, col_name: str, op_short: str, value):
        self.col_name = col_name
        self.op_short = op_short
        self.value = value

    def to_dict(self) -> dict:
        return {
            "type": _CMP_TYPE[self.op_short],
            "left": _attr(self.col_name),
            "right": _literal(self.value),
        }


class _In(_Expr):
    def __init__(self, col_name: str, values: list):
        self.col_name = col_name
        self.values = values

    def to_dict(self) -> dict:
        return {
            "type": "In",
            "value": _attr(self.col_name),
            "list": [_literal(v) for v in self.values],
        }


class _BinLogical(_Expr):
    def __init__(self, op_type: str, left: _Expr, right: _Expr):
        self.op_type = op_type
        self.left = left
        self.right = right

    def to_dict(self) -> dict:
        return {
            "type": self.op_type,
            "left": self.left.to_dict(),
            "right": self.right.to_dict(),
        }


class _Not(_Expr):
    def __init__(self, child: _Expr):
        self.child = child

    def to_dict(self) -> dict:
        return {"type": "Not", "child": self.child.to_dict()}


class Column:
    def __init__(self, name: str):
        self.name = name

    def __eq__(self, other):
        return _Cmp(self.name, "eq", other)

    def __ne__(self, other):
        return _Cmp(self.name, "ne", other)

    def __lt__(self, other):
        return _Cmp(self.name, "lt", other)

    def __le__(self, other):
        return _Cmp(self.name, "le", other)

    def __gt__(self, other):
        return _Cmp(self.name, "gt", other)

    def __ge__(self, other):
        return _Cmp(self.name, "ge", other)

    def in_(self, values):
        return _In(self.name, list(values))

    def not_in(self, values):
        return _Not(_In(self.name, list(values)))

    def __hash__(self):
        return hash(self.name)

    def __repr__(self):
        return f"Column({self.name!r})"


def filter(expr) -> str:
    """Serialize an expression to the Catalyst-style condition JSON string.

    Returns the **condition** node only — server wraps it in `{operator: "Filter", ...}`.
    """
    if isinstance(expr, _Expr):
        return json.dumps(expr.to_dict())
    if isinstance(expr, str):
        return expr
    raise TypeError(f"filter() expects a Column expression or str, got {type(expr)}")
