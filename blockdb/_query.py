"""Query — the chain `table.filter(...).query()` builds.

    table = NormalTable("demo.records")

    rows = table.filter(C.category == "Transfer").query(limit=100, order_by="amount DESC")
    rows = table.filter(C.category == "Transfer").select(C.id, C.amount).scan()
    for row in table.filter(C.amount > 100).scan_iter():
        ...

The chain only collects conditions and columns; nothing is sent until `query()` / `scan()` /
`scan_iter()`. Each of those runs on its own, so the same query object can be used more than once,
and `filter()` / `select()` return a new query rather than mutating the receiver -- a shared prefix
can branch without the branches leaking into each other.

**`query` and `scan` are two different services, not two ways to page.** `query` is the online
read: it takes offset / limit / order_by and is the one subject to the per-instance rate limit.
`scan` streams instead, takes no ordering or paging, and is meant for reading a lot of rows.
Reach for `scan_iter` when the result does not comfortably fit in memory.

`select()` only reaches the server on the scan side, whose request is a whole SQL statement. The
online read's request has no field for columns, so `query()` warns and returns every column.
"""

import sys

from blockdb._column import Column, _Expr, _BinLogical, _sql_ident
from blockdb._errors import explained, explained_iter
from blockdb._grpc_client import blockdb as _client


def _column_name(col) -> str:
    if isinstance(col, Column):
        return col.name
    if isinstance(col, str) and col:
        return col
    raise TypeError(f"select() takes columns such as `C.amount` or 'amount', got {col!r}")


class Query:
    """A table plus the conditions and columns collected so far. Built by `table.filter()` /
    `table.select()`, not directly."""

    __slots__ = ("_table_id", "_condition", "_columns")

    def __init__(self, table_id: str, condition=None, columns=()):
        self._table_id = table_id
        self._condition = condition
        self._columns = tuple(columns)

    def filter(self, expr) -> "Query":
        """Add a condition. Repeated calls are joined with AND."""
        if not isinstance(expr, _Expr):
            raise TypeError(
                f"filter() takes a column expression such as `C.amount > 100`, got "
                f"{type(expr).__name__}")
        combined = expr if self._condition is None else _BinLogical("And", self._condition, expr)
        return Query(self._table_id, combined, self._columns)

    def select(self, *columns) -> "Query":
        """Read only these columns: `.select(C.id, C.amount)` or `.select("id", "amount")`.

        A second select() replaces the first rather than adding to it. Honoured by `scan()` /
        `scan_iter()`; `query()` cannot select columns and returns them all (with a warning).
        """
        if not columns:
            raise ValueError("select() needs at least one column")
        return Query(self._table_id, self._condition, [_column_name(c) for c in columns])

    @property
    def where(self) -> str:
        """The compiled SQL condition, empty when nothing has been filtered. Worth printing when a
        query answers something unexpected."""
        return "" if self._condition is None else self._condition.to_sql()

    @explained("NormalTable.query")
    def query(self, offset: int = 0, limit: int = 0, order_by: str = "") -> list:
        """Run it as an online read and return list[dict].

        `limit=0` means no limit, which is the server's own default; `order_by` is SQL
        (`"amount DESC, id ASC"`). Always returns every column -- see select().
        """
        if self._columns:
            print(f"[blockdb] warning: select({', '.join(self._columns)}) has no effect on "
                  f"query(): the online read cannot pick columns, so every column is returned. "
                  f"Use scan() / scan_iter() to read only the selected columns.",
                  file=sys.stderr, flush=True)
        return _client.filter_rows(self._table_id, self.where, order_by, limit, offset)

    @explained("NormalTable.scan")
    def scan(self) -> list:
        """Run it as a scan and return every matching row at once."""
        return _client.scan(self._sql())

    @explained_iter("NormalTable.scan_iter")
    def scan_iter(self):
        """Run it as a scan and yield row by row, without holding the whole result."""
        return _client.scan_iter(self._sql())

    def _sql(self) -> str:
        # The scan service rejects ORDER BY / LIMIT, so a scan carries the columns and the
        # condition and nothing else; sort or cut the result on this side.
        cols = ", ".join(_sql_ident(c) for c in self._columns) if self._columns else "*"
        sql = f"SELECT {cols} FROM " + _sql_ident(self._table_id)
        where = self.where
        if where:
            sql += " WHERE " + where
        return sql

    def __repr__(self):
        parts = [repr(self._table_id)]
        if self._columns:
            parts.append("select " + ", ".join(self._columns))
        if self.where:
            parts.append(self.where)
        return f"Query({', '.join(parts)})"
