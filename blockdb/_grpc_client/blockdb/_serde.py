"""Value ↔ Python + ResultSet → list[dict].

ResultSet deserialization uses LogicalType to restore the correct Python type per column.
"""

import datetime as _dt
import json as _json


def _import_pb2():
    import blockdb._grpc_client as grpc_client  # noqa: F401  # 保证 pb2 path 注入
    import common_pb2
    return common_pb2


def _datetime_to_rfc3339(dt: _dt.datetime) -> str:
    """datetime → RFC3339 字符串（TIMESTAMP 列的写入口径）。

    naive（无 tzinfo）当作 UTC；tz-aware 保留其偏移。'+00:00' 归一成 'Z'，与读路径
    （restore_value 把服务端的 RFC3339 还原成 datetime）口径一致。
    """
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=_dt.timezone.utc)
    s = dt.isoformat()
    if s.endswith("+00:00"):
        s = s[:-6] + "Z"
    return s


def py_to_value(v):
    """Python 值 → common_pb2.Value（按类型分发到 oneof）。

    TIMESTAMP/DATE 列服务端按字符串存取，故 datetime/date 在这里 format 成
    RFC3339 / 'YYYY-MM-DD' 字符串后落到 string_value——用户既可传字符串，也可
    直接传 datetime/date。注意 datetime 是 date 的子类，必须先判 datetime。

    LIST/DICT/JSON 列同样按字符串存取：list/dict 在这里 json.dumps 成 JSON
    字符串后落到 string_value，与读路径 restore_value 的 json.loads 对称
    （写进去是 list/dict，读回来还是 list/dict）。
    """
    pb = _import_pb2()
    val = pb.Value()
    if v is None:
        return val  # 无 oneof 被设置 = null
    if isinstance(v, bool):
        val.bool_value = v
    elif isinstance(v, _dt.datetime):
        val.string_value = _datetime_to_rfc3339(v)
    elif isinstance(v, _dt.date):
        val.string_value = v.isoformat()  # 'YYYY-MM-DD'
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

    restore 函数按列 resolve 一次、行循环内直接调用——logical_type 是列级属性，
    逐 cell 重复 normalize（enum 构造 + 正则）在大扫描里会成为 CPU 热点。
    """
    from blockdb._logical_type import resolve_restorer
    col_meta = [(c.name, resolve_restorer(c.logical_type)) for c in rs.columns]
    n_cols = len(col_meta)
    out = []
    for row in rs.rows:
        d = {}
        for i, cell in enumerate(row.values):
            if i < n_cols:
                name, restore = col_meta[i]
                d[name] = restore(value_to_py(cell))
            else:
                d[f"col_{i}"] = value_to_py(cell)
        out.append(d)
    return out


def _cond_mode(mode):
    """'if_smaller'/'if_larger'（或 smaller/larger）→ common_pb2.ConditionalUpdateMode."""
    pb = _import_pb2()
    m = str(mode).lower().lstrip("_")
    table = {
        "if_smaller": pb.ConditionalUpdateMode.UPDATE_IF_SMALLER,
        "smaller":    pb.ConditionalUpdateMode.UPDATE_IF_SMALLER,
        "if_larger":  pb.ConditionalUpdateMode.UPDATE_IF_LARGER,
        "larger":     pb.ConditionalUpdateMode.UPDATE_IF_LARGER,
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
    pb = _import_pb2()
    cond_col, mode = condition
    if not cond_col or cond_col == "id":
        raise ValueError("upsert condition column 不能为空，且不能是主键 'id'")
    cond = pb.UpsertCondition()
    cond.column = cond_col
    cond.mode = _cond_mode(mode)
    return cond


def rows_to_writerows(rows: list) -> list:
    """list[dict] → list[common_pb2.WriteRow]."""
    pb = _import_pb2()
    out = []
    for row in rows:
        wr = pb.WriteRow()
        for k, v in row.items():
            wr.fields[k].CopyFrom(py_to_value(v))
        out.append(wr)
    return out
