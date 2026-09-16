"""Query — the chain `table.filter(...).query()` builds.

    table = NormalTable("demo.records")

    rows = table.filter(C.category == "Transfer").query(limit=100, order_by="amount DESC")
    rows = table.filter(C.category == "Transfer").scan()
    for row in table.filter(C.amount > 100).scan_iter():
        ...

The chain only collects conditions; nothing is sent until `query()` / `scan()` / `scan_iter()`.
Each of those runs on its own, so the same query object can be used more than once, and `filter()`
returns a new query rather than mutating the receiver -- a shared prefix can branch without the
branches leaking into each other.

**`query` and `scan` are two different services, not two ways to page.** `query` is the online
read: it takes offset / limit / order_by and is the one subject to the per-instance rate limit.
`scan` streams instead, takes no ordering or paging, and is meant for reading a lot of rows.
Reach for `scan_iter` when the result does not comfortably fit in memory.
"""

from blockdb._column import _Expr, _BinLogical, _sql_ident
from blockdb._grpc_client import blockdb as _client


class Query:
    """A table plus the conditions collected so far. Built by `table.filter()`, not directly."""

    __slots__ = ("_table_id", "_condition")

    def __init__(self, table_id: str, condition=None):
        self._table_id = table_id
        self._condition = condition

    def filter(self, expr) -> "Query":
        """Add a condition. Repeated calls are joined with AND."""
        if not isinstance(expr, _Expr):
            raise TypeError(
                f"filter() takes a column expression such as `C.amount > 100`, got "
                f"{type(expr).__name__}")
        combined = expr if self._condition is None else _BinLogical("And", self._condition, expr)
        return Query(self._table_id, combined)

    @property
    def where(self) -> str:
        """The compiled SQL condition, empty when nothing has been filtered. Worth printing when a
        query answers something unexpected."""
        return "" if self._condition is None else self._condition.to_sql()

    def query(self, offset: int = 0, limit: int = 0, order_by: str = "") -> list:
        """Run it as an online read and return list[dict].

        `limit=0` means no limit, which is the server's own default; `order_by` is SQL
        (`"amount DESC, id ASC"`).
        """
        return _client.filter_rows(self._table_id, self.where, order_by, limit, offset)

    def scan(self) -> list:
        """Run it as a scan and return every matching row at once."""
        return _client.scan(self._sql())

    def scan_iter(self):
        """Run it as a scan and yield row by row, without holding the whole result."""
        return _client.scan_iter(self._sql())

    def _sql(self) -> str:
        # The scan service rejects ORDER BY / LIMIT, so a scan carries the condition and nothing
        # else; sort or cut the result on this side.
        sql = "SELECT * FROM " + _sql_ident(self._table_id)
        where = self.where
        if where:
            sql += " WHERE " + where
        return sql

    def __repr__(self):
        where = self.where
        return f"Query({self._table_id!r}{', ' + where if where else ''})"
