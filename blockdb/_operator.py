"""Operator pipeline — chainable filter / deduplicate, serializes to Substrait-style JSON.

用法（只构造 AST，blockx 那边还没接，暂不联调）：

    from blockdb import Column
    from blockdb._operator import filter

    op = (
        filter(
            (Column('value') > 0) &
            ((Column('name') == 'Transfer') | (Column('name') == 'Deposit'))
        )
        .deduplicate(Column('tx_id'), Column('from_addr'))
    )
    op.to_dict()    # → {"relations": [...]}
    op.to_json()    # → str

输出格式约定（参考组长给的 substrait 子集，只覆盖 read / filter / deduplicate）：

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

约定：
- `named_table.names = ["source_table"]` 是占位；blockx 拼到具体 source 时由
  服务端按 trigger 表名重写（或后续暴露 `read(table)` 入口让用户显式指定）。
- `base_schema.names` 收集流水线引用过的列，按**首次出现的顺序**排（filter
  扫描里 selection placeholder 的出现顺序 → deduplicate keys 顺序）。
- 所有 selection 节点的 `struct_field.field` 是 `base_schema.names` 里的下标。
- 比较 / 逻辑算子用 substrait 函数名：equal / not_equal / lt / lte / gt / gte /
  and / or / not。
- 字面量用 i64 / fp64 / string / boolean / binary（hex）；python int 一律 i64。

实现要点：
- 复用 `blockdb._column` 里的 `_Expr / _Cmp / _BinLogical / _Not / _In` 不再
  搞一套表达式类（Column 重载已经能拿到完整 AST）。
- selection 在构造期先用 `{"_col_name": name}` 占位，`to_dict()` 时一次性扫描收集
  列名 → 重写成 `{"field": idx}`，避免用户一边构造一边声明 schema。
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
        # 默认 i32（对齐 blockx 已发布的解释器示例）；超 32 位再 i64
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
        # substrait 没有原生 in，用 equal 链 + or 展开（2+ values 时折叠）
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
    """链式 operator pipeline。用 `Operator().filter(...).deduplicate(...)` 链式构造。

    注意：不支持级联 filter——连写 `.filter(A).filter(B)` 会拆成多个 filter 算子、
    可能阻断谓词下推，直接报错。请合并成一个：`.filter(A & B)`。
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
        # 1) 收集所有引用列（first-seen 顺序）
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

        # 2) clone & 把 selection placeholder 重写成 field 下标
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
    """新建 operator 链并附加一个 filter 步骤。"""
    return Operator().filter(expr)


def deduplicate(*cols) -> Operator:
    """新建 operator 链并附加一个 deduplicate 步骤（也允许作为链首）。"""
    return Operator().deduplicate(*cols)
