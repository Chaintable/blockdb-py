"""Value ↔ Python + ResultSet → list[dict].

ResultSet deserialization uses LogicalType to restore the correct Python type per column.
"""

import json as _json

import blockdb._grpc_client as grpc_client  # noqa: F401  # 保证 pb2 path 注入

import common_pb2  # noqa: E402

from blockdb._logical_type import resolve_oneof_field, resolve_restorer


def py_to_value(v):
    """Python 值 → common_pb2.Value（按类型分发到 oneof）。

    TIMESTAMP/DATE 列服务端按字符串存取，写入统一直面字符串（TIMESTAMP=RFC3339、
    DATE='YYYY-MM-DD'），与读路径（restore_value 原样返回字符串）口径一致；不再接受
    datetime/date（传进来会走到末尾 raise TypeError）。

    LIST/DICT/JSON 列同样按字符串存取：list/dict 在这里 json.dumps 成 JSON
    字符串后落到 string_value，与读路径 restore_value 的 json.loads 对称
    （写进去是 list/dict，读回来还是 list/dict）。
    """
    val = common_pb2.Value()
    if v is None:
        return val  # 无 oneof 被设置 = null
    if isinstance(v, bool):
        val.bool_value = v
    elif isinstance(v, int):
        val.int_value = v
    elif isinstance(v, float):
        val.double_value = v
    elif isinstance(v, str):
        val.string_value = v
    elif isinstance(v, (bytes, bytearray)):
        val.bytes_value = bytes(v)
    elif isinstance(v, (list, dict)):
        val.string_value = _json.dumps(v, ensure_ascii=False)
    else:
        raise TypeError(f"unsupported Value type: {type(v).__name__}")
    return val


def value_to_py(val):
    """common_pb2.Value → Python 值（按 oneof kind 读）。"""
    kind = val.WhichOneof("kind")
    if kind is None:
        return None
    return getattr(val, kind)


def resultset_to_rows(rs) -> list:
    """common_pb2.ResultSet → list[dict]，列名对齐 ColumnMeta.name，类型按 LogicalType 还原。

    大扫描里这里是客户端 CPU 的大头（protobuf 解析本身是 C 干的，只占几个百分点，
    其余全花在逐 cell 的 Python 上），所以按列把能预先算的都算掉：

      1. restore 函数、预期 oneof 字段都按列 resolve 一次——logical_type 是列级属性，
         逐 cell 重算 normalize（enum 构造 + 正则）纯属浪费；
      2. 列类型已经预告了值落在哪个 oneof 字段（resolve_oneof_field），直接读该字段，
         省掉每个 cell 一次 WhichOneof + 一次按名字 getattr。

    第 2 条的正确性靠 proto3 的一条性质：oneof 里没被选中的字段读出来必然是默认值
    （""/0/0.0/False），全是假值。所以读到**真值**就证明预期猜对了、可以直接用（这些
    字段的 restore 对已经是目标类型的值是恒等）；读到**假值**说明落在 {null、真的 ""/0、
    服务端塞了别的字段} 三者之一，此时才回到原来那条逐 cell 的通路去分辨。也就是说所有
    拿不准的情况都还走老逻辑，快路径只吃「猜对且非空」这一种。
    """
    col_meta = [
        (c.name, resolve_oneof_field(c.logical_type), resolve_restorer(c.logical_type))
        for c in rs.columns
    ]
    n_cols = len(col_meta)
    out = []
    for row in rs.rows:
        d = {}
        for i, cell in enumerate(row.values):
            if i >= n_cols:                  # 列数对不上：多出来的 cell 按位置兜底命名
                d[f"col_{i}"] = value_to_py(cell)
                continue
            name, field, restore = col_meta[i]
            if field is not None:
                v = getattr(cell, field)
                if v:                        # 猜对且非空 → 已是目标类型，restore 是恒等
                    d[name] = v
                    continue
            kind = cell.WhichOneof("kind")   # 假值 / 没有快路径 → 老通路
            d[name] = restore(getattr(cell, kind)) if kind is not None else None
        out.append(d)
    return out


def _cond_mode(mode):
    """'if_smaller'/'if_larger'（或 smaller/larger）→ common_pb2.ConditionalUpdateMode."""
    m = str(mode).lower().lstrip("_")
    table = {
        "if_smaller": common_pb2.ConditionalUpdateMode.UPDATE_IF_SMALLER,
        "smaller":    common_pb2.ConditionalUpdateMode.UPDATE_IF_SMALLER,
        "if_larger":  common_pb2.ConditionalUpdateMode.UPDATE_IF_LARGER,
        "larger":     common_pb2.ConditionalUpdateMode.UPDATE_IF_LARGER,
    }
    if m not in table:
        raise ValueError(
            f"unsupported upsert condition mode: {mode!r}; use 'if_smaller' or 'if_larger'")
    return table[m]


def build_upsert_condition(condition):
    """(column, mode) → common_pb2.UpsertCondition；condition 为 None 时返回 None。

    「条件 upsert」：condition 形如 (column, mode)，mode ∈ {"if_smaller", "if_larger"}：
    行已存在时，仅当新值的 column 比库里更小/更大才更新（行不存在则正常插入），可用于
    只增不减的余额/高度等单调写。column 不能是主键 'id'。

    服务端整批共用同一 condition，故放在「请求级」（UpsertRowsRequest /
    UpsertBlockRequest / UpsertBlockBundleRequest 的 condition 字段），而非逐行盖在
    WriteRow 上。返回的 pb 直接挂到请求的 condition 字段即可。
    """
    if condition is None:
        return None
    cond_col, mode = condition
    if not cond_col or cond_col == "id":
        raise ValueError("upsert condition column 不能为空，且不能是主键 'id'")
    cond = common_pb2.UpsertCondition()
    cond.column = cond_col
    cond.mode = _cond_mode(mode)
    return cond


def set_row_fields(wr, row) -> None:
    """把 dict 写进 `wr.fields`（就地设 oneof，不建临时 Value）。

    类型分发逐条对齐 py_to_value（含 bool 必须排在 int 前面——bool 是 int 的子类），
    唯一的差别是直接设到 map 项上，省掉「新建一个 Value + CopyFrom 整个拷进去」这两步；
    大批量写时这两步占了一半时间。序列化结果与 py_to_value + CopyFrom 逐字节相同。
    """
    fields = wr.fields
    for k, v in row.items():
        if v is None:
            fields[k]  # 只取一次就会建出空 entry = null（没有 oneof 被设置）
        elif isinstance(v, bool):
            fields[k].bool_value = v
        elif isinstance(v, int):
            fields[k].int_value = v
        elif isinstance(v, float):
            fields[k].double_value = v
        elif isinstance(v, str):
            fields[k].string_value = v
        elif isinstance(v, (bytes, bytearray)):
            fields[k].bytes_value = bytes(v)
        elif isinstance(v, (list, dict)):
            fields[k].string_value = _json.dumps(v, ensure_ascii=False)
        else:
            raise TypeError(f"unsupported Value type: {type(v).__name__}")


def rows_to_writerows(rows: list) -> list:
    """list[dict] → list[common_pb2.WriteRow]."""
    out = []
    for row in rows:
        wr = common_pb2.WriteRow()
        set_row_fields(wr, row)
        out.append(wr)
    return out
