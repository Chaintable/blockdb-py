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
    from blockdb.logical_type import restore_value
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
