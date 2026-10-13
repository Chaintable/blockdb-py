"""Value ↔ Python + ResultSet → list[dict].

ResultSet deserialization uses LogicalType to restore the correct Python type per column.
"""

import datetime as _dt
import decimal as _decimal
import json as _json

import blockdb._grpc_client as grpc_client  # noqa: F401  # makes sure the pb2 path is injected

import common_pb2  # noqa: E402

from blockdb._logical_type import resolve_oneof_field, resolve_restorer


class UnsupportedValue(TypeError):
    """A value of a type the wire has no slot for. Still a TypeError, as before; it carries the
    column so a caller looping over rows can add which row it was."""

    def __init__(self, value, column=None):
        self.value = value
        self.column = column
        t = type(value)
        name = t.__name__ if t.__module__ == "builtins" else f"{t.__module__}.{t.__name__}"
        where = f"column {column!r}: " if column is not None else ""
        super().__init__(f"{where}{name} values cannot be written; {_conversion_hint(value)}")


def _conversion_hint(v) -> str:
    """What to pass instead, for the types people actually hand over."""
    t = type(v)
    module = t.__module__.split(".")[0]
    if isinstance(v, _dt.datetime):
        return "pass an RFC3339 string instead, such as '2026-10-09T07:00:00Z'"
    if isinstance(v, _dt.date):
        return "pass a 'YYYY-MM-DD' string instead (d.isoformat())"
    if module == "numpy":  # what a pandas column hands out: numpy.int64, numpy.bool_, ...
        return "convert it to a plain Python value first with v.item() (or int(v) / float(v))"
    if isinstance(v, _decimal.Decimal):
        return "convert it with float(v) first"
    if isinstance(v, (tuple, set, frozenset)):
        return "pass a list instead"
    return "supported types are None, bool, int, float, str, bytes, list and dict"


# int_value is an int64. A Python int outside it can only be meant for a UINT256 column, which
# stores a decimal string anyway, so it goes over as one instead of overflowing protobuf.
_INT64_MIN, _INT64_MAX = -(1 << 63), (1 << 63) - 1


def in_row(err: UnsupportedValue, index: int) -> UnsupportedValue:
    """The same error, saying which row of the batch it came from (0-based)."""
    out = UnsupportedValue(err.value, err.column)
    out.args = (f"row {index}, {out.args[0]}",)
    return out


def py_to_value(v):
    """Python value -> common_pb2.Value (dispatched to the matching oneof by type).

    The server stores TIMESTAMP/DATE columns as strings, and writes face strings too
    (TIMESTAMP=RFC3339, DATE='YYYY-MM-DD'), matching the read path (where restore_value returns the
    string unchanged); datetime/date are no longer accepted (they fall through to the TypeError at
    the end).

    An int outside int64 goes into string_value as its decimal digits: only a UINT256 column can
    hold one, and UINT256 is stored as a string.

    LIST/DICT/JSON columns are stored as strings as well: a list/dict is json.dumps'ed into a JSON
    string here and put into string_value, symmetric with the json.loads in restore_value on the
    read path (write a list/dict, read a list/dict back).
    """
    val = common_pb2.Value()
    if v is None:
        return val  # no oneof set = null
    if isinstance(v, bool):
        val.bool_value = v
    elif isinstance(v, int):
        if _INT64_MIN <= v <= _INT64_MAX:
            val.int_value = v
        else:
            val.string_value = str(v)
    elif isinstance(v, float):
        val.double_value = v
    elif isinstance(v, str):
        val.string_value = v
    elif isinstance(v, (bytes, bytearray)):
        val.bytes_value = bytes(v)
    elif isinstance(v, (list, dict)):
        val.string_value = _json.dumps(v, ensure_ascii=False)
    else:
        raise UnsupportedValue(v)
    return val


def value_to_py(val):
    """common_pb2.Value -> Python value (read by oneof kind)."""
    kind = val.WhichOneof("kind")
    if kind is None:
        return None
    return getattr(val, kind)


def resultset_to_rows(rs) -> list:
    """common_pb2.ResultSet -> list[dict]; column names come from ColumnMeta.name and types are
    restored per LogicalType.

    In large scans this is where most of the client's CPU goes (protobuf parsing itself is done in
    C and accounts for a few percent, the rest is per-cell Python), so everything that can be
    computed per column is:

      1. the restore function and the expected oneof field are resolved once per column --
         logical_type is a column-level property and recomputing normalize (enum construction +
         regex) per cell is pure waste;
      2. the column type already says which oneof field holds the value (resolve_oneof_field), so
         that field is read directly, saving a WhichOneof plus a getattr by name per cell.

    Point 2 is correct thanks to a proto3 property: an unselected field of a oneof always reads back
    as its default (""/0/0.0/False), all falsy. So a **truthy** read proves the guess was right and
    can be used directly (restore is the identity for values already of the target type), while a
    **falsy** read means one of {null, a genuine ""/0, the server used another field} and only then
    falls back to the original per-cell path. In other words every uncertain case still takes the
    old path, and the fast path only covers "guessed right and non-empty".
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
            if i >= n_cols:                  # more cells than columns: fall back to positional names
                d[f"col_{i}"] = value_to_py(cell)
                continue
            name, field, restore = col_meta[i]
            if field is not None:
                v = getattr(cell, field)
                if v:                        # guessed right and non-empty -> already the target type, restore is the identity
                    d[name] = v
                    continue
            kind = cell.WhichOneof("kind")   # falsy / no fast path -> the old path
            d[name] = restore(getattr(cell, kind)) if kind is not None else None
        out.append(d)
    return out


def _cond_mode(mode):
    """'if_smaller'/'if_larger' (or smaller/larger) -> common_pb2.ConditionalUpdateMode."""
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
    """(column, mode) -> common_pb2.UpsertCondition; returns None when condition is None.

    A "conditional upsert": condition is (column, mode) with mode in {"if_smaller", "if_larger"}.
    When the row already exists it is only updated if the new value in that column is smaller/larger
    than the stored one (a missing row is inserted as usual), which suits monotonic writes such as
    balances or heights. The column must not be the primary key 'id'.

    The server applies one condition to the whole batch, so it lives at **request level** (the
    condition field of UpsertRowsRequest / UpsertBlockRequest) rather than being stamped onto every
    WriteRow. The returned pb can be attached to the request's condition field as is.
    """
    if condition is None:
        return None
    cond_col, mode = condition
    if not cond_col or cond_col == "id":
        raise ValueError("the upsert condition column must not be empty, nor the primary key 'id'")
    cond = common_pb2.UpsertCondition()
    cond.column = cond_col
    cond.mode = _cond_mode(mode)
    return cond


def set_row_fields(wr, row) -> None:
    """Write a dict into `wr.fields` (setting the oneof in place, with no temporary Value).

    The type dispatch matches py_to_value case by case (including bool coming before int -- bool
    subclasses int); the only difference is setting the map entry directly, which saves the two
    steps of "allocate a Value and CopyFrom the whole thing into place" -- those two took half the
    time of a bulk write. The serialised result is byte-identical to py_to_value + CopyFrom.
    """
    fields = wr.fields
    for k, v in row.items():
        if v is None:
            fields[k]  # a single access creates an empty entry = null (no oneof set)
        elif isinstance(v, bool):
            fields[k].bool_value = v
        elif isinstance(v, int):
            if _INT64_MIN <= v <= _INT64_MAX:
                fields[k].int_value = v
            else:
                fields[k].string_value = str(v)
        elif isinstance(v, float):
            fields[k].double_value = v
        elif isinstance(v, str):
            fields[k].string_value = v
        elif isinstance(v, (bytes, bytearray)):
            fields[k].bytes_value = bytes(v)
        elif isinstance(v, (list, dict)):
            fields[k].string_value = _json.dumps(v, ensure_ascii=False)
        else:
            raise UnsupportedValue(v, k)


def add_writerows(repeated, rows) -> None:
    """Append rows (list[dict]) to a request's repeated WriteRow field, filling each in place.

    Preferred over passing rows_to_writerows(...) to a request constructor, which builds every
    WriteRow once and then has protobuf copy it into the request -- about a third of a write's
    client time. The message is the same (map entries may serialise in another order, which
    carries no meaning).
    """
    try:
        for row in rows:
            set_row_fields(repeated.add(), row)
    except UnsupportedValue as e:
        # The failing row was the last one added; counting it this way keeps the loop as it was.
        raise in_row(e, len(repeated) - 1) from None


def rows_to_writerows(rows: list) -> list:
    """list[dict] → list[common_pb2.WriteRow]."""
    out = []
    for row in rows:
        wr = common_pb2.WriteRow()
        try:
            set_row_fields(wr, row)
        except UnsupportedValue as e:
            raise in_row(e, len(out)) from None
        out.append(wr)
    return out
