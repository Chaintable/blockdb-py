"""L1 Table — blockDB row-level table.

A thin wrapper: every method delegates to the `grpc_client.blockdb` dispatcher, keeping the
grpc_client layer unaware of higher-level semantics.
"""

from blockdb._grpc_client import blockdb as _client


class Table:
    def __init__(self, name: str):
        self.name = name

    def __repr__(self):
        return f"Table({self.name!r})"

    def get_row(self, row_id):
        return _client.get_row(self.name, row_id)

    def batch_get_rows(self, row_ids):
        return _client.batch_get_rows(self.name, row_ids)

    def filter_rows(self, filters: str = "", order_by: str = "",
                    limit: int = 0, offset: int = 0):
        return _client.filter_rows(self.name, filters, order_by, limit, offset)

    def scan(self, sql: str) -> list:
        """Buffered scan: pulls everything at once and returns list[dict]. Use scan_iter for large
        tables.

        The server's ScanRequest now takes one complete SQL statement (proto: `string sql = 1`)
        that the caller assembles, and this method just forwards it -- `self.name` takes no part in
        building the SQL, so put it in the FROM clause yourself.
        """
        return _client.scan(sql)

    def scan_iter(self, sql: str):
        """Streaming scan: a generator yielding row by row."""
        return _client.scan_iter(sql)

    def upsert_rows(self, rows, sync: bool = False, condition=None):
        """Insert or update rows.

        With condition=(column, "if_smaller"|"if_larger") this becomes a conditional upsert: when
        the row already exists it is only updated if the new value in that column is smaller/larger
        than the stored one (a missing row is still inserted), which suits monotonic writes such as
        balances or heights. The column must not be the primary key id, and the whole batch shares
        one condition.
        """
        return _client.upsert_rows(self.name, rows, sync, condition)

    def batch_upsert_rows(self, rows, condition=None, update_columns=None):
        """Bulk upsert: the row data is uploaded via S3 and only metadata travels over gRPC;
        returns a job_id.

        Use this when there are many rows (more than one gRPC message can hold); for a few rows
        upsert_rows is more direct. The import runs asynchronously on the server, so this returning
        does not mean the data is stored and the import result is not available here -- check the
        `<table>._write` table for status, and use cancel_batch_write_job(job_id) to back out after
        submitting.

        When update_columns is empty the server infers the non-id columns to update from the first
        row; when given, only those columns are updated, and **rows must then contain no columns
        beyond them** (one extra column fails the job), while the condition column must be in
        update_columns.
        """
        return _client.batch_upsert_rows(self.name, rows, condition, update_columns)

    def cancel_batch_write_job(self, job_id):
        """Cancel a submitted batch write job (idempotent; cancelling a finished import does not roll it back)."""
        return _client.cancel_batch_write_job(self.name, job_id)

    def delete_rows(self, row_ids, sync: bool = False):
        return _client.delete_rows(self.name, row_ids, sync)

    @property
    def meta(self):
        raise NotImplementedError("Phase 8 -- the Meta proto is not finalised yet")
