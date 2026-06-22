"""Value ↔ Python + ResultSet → list[dict].

ResultSet deserialization uses LogicalType to restore the correct Python type per column.
"""


def _import_pb2():
    import blockdb._grpc_client as grpc_client  # noqa: F401  # 保证 pb2 path 注入
    import common_pb2
    return common_pb2


def py_to_value(v):
    """Python 值 → common_pb2.Value（按类型分发到 oneof）。"""
    pb = _import_pb2()
    val = pb.Value()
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
    """common_pb2.ResultSet → list[dict]，列名对齐 ColumnMeta.name，类型按 LogicalType 还原。"""
    from blockdb._logical_type import restore_value
    col_meta = [(c.name, c.logical_type) for c in rs.columns]
    out = []
    for row in rs.rows:
        d = {}
        for i, cell in enumerate(row.values):
            name, lt = col_meta[i] if i < len(col_meta) else (f"col_{i}", "")
            raw = value_to_py(cell)
            d[name] = restore_value(lt, raw) if lt else raw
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


def rows_to_writerows(rows: list, condition=None) -> list:
    """list[dict] → list[common_pb2.WriteRow].

    condition：可选的「条件 upsert」。形如 (column, mode)，mode ∈
    {"if_smaller", "if_larger"}：行已存在时，仅当新值的 column 比库里更小/更大
    才更新（行不存在则正常插入）。column 不能是主键 'id'。服务端要求整批共用同一
    condition，故这里给每个 WriteRow 盖同一个。仅 L1 table.upsert_rows 生效。
    """
    pb = _import_pb2()
    cond_col = cond_mode = None
    if condition is not None:
        cond_col, mode = condition
        if not cond_col or cond_col == "id":
            raise ValueError("upsert condition column 不能为空，且不能是主键 'id'")
        cond_mode = _cond_mode(mode)
    out = []
    for row in rows:
        wr = pb.WriteRow()
        for k, v in row.items():
            wr.fields[k].CopyFrom(py_to_value(v))
        if cond_col is not None:
            wr.condition.column = cond_col
            wr.condition.mode = cond_mode
        out.append(wr)
    return out
