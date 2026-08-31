"""L2 TimeTable — blockDB time-level table.

A sibling of BlockTable: it describes an object's state sequence over physical time. A thin
wrapper delegating to `grpc_client.blockdb`; every time_at -- the argument of
get_value/upsert_time_rows and the per-row one of batch_upsert_time_rows alike -- is only
normalised to RFC3339 here, never rounded: bucketing is entirely the server's business.
"""

from blockdb._grpc_client import blockdb as _client
from blockdb._time_str import to_rfc3339 as _to_rfc3339


class TimeTable:
    def __init__(self, name: str):
        self.name = name

    def __repr__(self):
        return f"TimeTable({self.name!r})"

    def get_value(self, row_id, time_at):
        """Look up row_id's state value at time_at; returns a dict or None.

        time_at is passed through as given (any accepted spelling, normalised to RFC3339): the
        server resolves which bucket it falls into, so reads and writes agree without the SDK
        rounding anything.
        """
        return _client.get_value(self.name, str(row_id), _to_rfc3339(time_at))

    def upsert_time_rows(self, time_at, rows, sync: bool = False):
        """Bulk write rows ([{id, value}, ...]) at time_at; returns a job_id.

        All rows share this one time_at (a row carrying its own is ignored by the server). It is
        not rounded here -- the server buckets it, by age: minute buckets within 3 days, hour
        within 100 days, day beyond.
        """
        return _client.upsert_time_rows(self.name, _to_rfc3339(time_at), rows, sync)

    def batch_upsert_time_rows(self, rows):
        """Bulk write points ([{id, time_at, value}, ...]): the row data is uploaded via S3 and only
        metadata travels over gRPC; returns a job_id.

        Unlike upsert_time_rows, every row carries its own time_at, so one call can cover any time
        range -- which is what makes this the backfill path. Use it when there are many points (more
        than one gRPC message can hold); for a handful sharing one instant upsert_time_rows is more
        direct.

        Each row must carry exactly the three fixed columns and no others, all non-null; time_at
        takes the usual spellings ('2026-08-27T10:00:00Z', '2026-08-27 10:00:00', a datetime) and,
        as everywhere else, is not rounded here -- the server buckets it by age (minute within 3
        days, hour within 100 days, day beyond) and, within one bucket, keeps the point with the
        largest time_at. So backfilling old history at minute resolution keeps one point per hour
        or per day, not per minute.

        Size one job at around a million points (cap yourself at two): the server holds a whole time
        payload in memory -- it has to align, dedup and compact the batch against itself before any
        of it can be written -- so the real ceiling is worker memory, not the 5 GiB an S3 upload
        allows. Split **on id boundaries**, never mid-id: compaction only ever happens within one
        job, and the worker runs several jobs of one table in parallel.

        The import runs asynchronously on the server: this returning means the job was submitted,
        not that the data is stored, and a rejected job records no reason anywhere. Check the
        `<table>._write` table for status, and use cancel_batch_write_job(job_id) to back out after
        submitting.
        """
        return _client.batch_upsert_time_rows(self.name, rows)

    def cancel_batch_write_job(self, job_id):
        """Cancel a submitted batch write job (idempotent; cancelling a finished import does not roll it back)."""
        return _client.cancel_batch_write_job(self.name, job_id)

    @property
    def meta(self):
        """Like Table.meta / BlockTable.meta, the meta service is hidden from users.

        If the metadata really is needed, go through
        `blockdb._grpc_client.blockdb.get_time_table(name)` (an internal advanced interface, not a
        user API).
        """
        raise NotImplementedError(
            "TimeTable.meta is not exposed to users; "
            "use blockdb._grpc_client.blockdb.get_time_table(name) instead."
        )
