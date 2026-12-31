"""NormalTable -- blockDB's row-level table.

A thin wrapper: every method delegates to the `grpc_client.blockdb` dispatcher, keeping the
grpc_client layer unaware of higher-level semantics.
"""

from blockdb._condition import normalize_condition as _normalize_condition
from blockdb._errors import explained, explained_iter
from blockdb._grpc_client import blockdb as _client
from blockdb._query import Query
from blockdb._removed import NORMAL_TABLE_METHODS, RemovedMethodHints
from blockdb._rows import require_uniform_columns as _require_uniform_columns


class NormalTable(RemovedMethodHints):
    """A plain row table, addressed by its business primary key.

    It carries no anchor: unlike the block and time tables, a row here has one current value
    rather than a history to read at some point in the past.
    """

    _removed_methods = NORMAL_TABLE_METHODS

    def __init__(self, table_id: str):
        self.name = table_id

    def __repr__(self):
        return f"NormalTable({self.name!r})"

    @explained("NormalTable.get")
    def get(self, row_id):
        """The row with this primary key, or None."""
        return _client.get_row(self.name, row_id)

    @explained("NormalTable.get_many", rows_arg=0, waited=True)
    def get_many(self, row_ids):
        """One entry per requested id, in the same order; an id with no row is None.

        Aligning by position is what makes `zip(row_ids, table.get_many(row_ids))` work without
        knowing which column holds the primary key. `get_many([a, b, c])` answers exactly what
        `[get(a), get(b), get(c)]` would, in one round trip.
        """
        return _client.batch_get_rows(self.name, row_ids)

    def filter(self, expr) -> Query:
        """Start a query: `table.filter(C.amount > 100).query(limit=100)`.

        Nothing is sent here -- the condition is collected and the read happens in `query()` /
        `scan()` / `scan_iter()`. See `blockdb._query.Query` for what separates the two.
        """
        return Query(self.name).filter(expr)

    def select(self, *columns) -> Query:
        """Start a query that reads only these columns: `table.select(C.id, C.amount).scan()`.

        Chains with filter() in either order. Only scan() / scan_iter() honour it; query()
        returns every column. See `blockdb._query.Query.select`.
        """
        return Query(self.name).select(*columns)

    def query(self, offset: int = 0, limit: int = 0, order_by: str = "") -> list:
        """The whole table as an online read, for when there is nothing to filter on.

        `table.filter(...).query(...)` is the same call with a condition.
        """
        return Query(self.name).query(offset=offset, limit=limit, order_by=order_by)

    @explained("NormalTable.find")
    def find(self, filters: str = "", order_by: str = "",
             limit: int = 0, offset: int = 0):
        """Online read with a hand-written SQL condition.

        `filter()` is the spelling to reach for: it builds the same condition from `C` expressions
        and quotes the values for you. `find` stays for conditions the expression form cannot
        express yet.
        """
        return _client.filter_rows(self.name, filters, order_by, limit, offset)

    @explained("NormalTable.scan")
    def scan(self, sql: str = None) -> list:
        """Buffered scan returning list[dict]. With no argument, the whole table, every column.

        For part of the table or some of the columns, chain it: `table.filter(...).scan()`,
        `table.select(...).scan()`. Passing `sql` scans that complete statement as-is -- the FROM
        clause is the caller's to write and `self.name` takes no part in it; it stays only for what
        the chain cannot express yet (expressions, joins).
        """
        if sql is None:
            return Query(self.name).scan()
        return _client.scan(sql)

    @explained_iter("NormalTable.scan_iter")
    def scan_iter(self, sql: str = None):
        """Streaming scan, a generator yielding row by row. With no argument, the whole table.

        Same as scan() otherwise; reach for it when the result may not fit in memory.
        """
        if sql is None:
            return Query(self.name).scan_iter()
        return _client.scan_iter(sql)

    @explained("NormalTable.write", rows_arg=0, waited=True)
    def write(self, rows, condition=None) -> bool:
        """Insert or update rows; True once the server has taken the request.

        With condition=(column, IF_SMALLER | IF_LARGER) this becomes a conditional write: when the
        row already exists it is only updated if the new value in that column is smaller/larger
        than the stored one (a missing row is still inserted), which suits monotonic writes such as
        balances or heights. The column must not be the primary key id, and the whole batch shares
        one condition.

        Anything that goes wrong raises rather than answering False.
        """
        _client.upsert_rows(self.name, rows, _normalize_condition(condition))
        return True

    @explained("NormalTable.batch_write", waited=True)
    def batch_write(self, rows, condition=None) -> bool:
        """Bulk write: the row data is uploaded via S3 and only metadata travels over gRPC.

        Use this when there are many rows (more than one gRPC message can hold); for a few rows
        write() is more direct.

        **True means the job was submitted, not that the data is stored.** The import runs
        asynchronously on the server and its result is not available here.

        Every row must carry the same set of columns: the server takes the columns to update from
        the first row and rejects any later row that differs. It is checked here too so a mismatch
        surfaces at the call site, rather than minutes later as a job that failed after uploading
        everything.
        """
        rows = _require_uniform_columns(rows)
        _client.batch_upsert_rows(self.name, rows, _normalize_condition(condition))
        return True

    @explained("NormalTable.delete", rows_arg=0)
    def delete(self, row_ids) -> bool:
        """Delete rows by primary key; True once the server has taken the request."""
        _client.delete_rows(self.name, row_ids)
        return True

    @property
    def meta(self):
        raise NotImplementedError(
            "NormalTable.meta is not exposed to users; "
            "use blockdb._grpc_client.blockdb.get_table(name) instead.")
