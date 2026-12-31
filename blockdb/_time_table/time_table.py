"""TimeTable -- blockDB's time-level table.

A sibling of the block tables: it describes an object's state sequence over physical time, so its
anchor is an instant rather than a block.

    TimeTable(table_id)            # reads the latest state
    TimeTable(table_id, time_at)   # reads as of that instant

Every time_at is only normalised to RFC3339 here, never rounded: bucketing is entirely the
server's business.
"""

from blockdb._errors import explained
from blockdb._grpc_client import blockdb as _client
from blockdb._removed import TIME_TABLE_METHODS, RemovedMethodHints
from blockdb._time_str import to_rfc3339 as _to_rfc3339


class TimeTable(RemovedMethodHints):
    _removed_methods = TIME_TABLE_METHODS

    def __init__(self, table_id: str, time_at=None):
        self.name = table_id
        self.time_at = None if time_at is None else _to_rfc3339(time_at)

    def __repr__(self):
        if self.time_at is None:
            return f"TimeTable({self.name!r})"
        return f"TimeTable({self.name!r}, {self.time_at!r})"

    @explained("TimeTable.get")
    def get(self, row_id):
        """This object's state as of the table's instant, or None.

        The instant is passed through as given (any accepted spelling, normalised to RFC3339): the
        server resolves which bucket it falls into, so reads and writes agree without the SDK
        rounding anything.
        """
        return _client.get_value(self.name, str(row_id), self.time_at or "")

    @explained("TimeTable.get_many", rows_arg=0, waited=True)
    def get_many(self, row_ids):
        """One entry per requested id, in the same order; an id with no row is None."""
        return _client.batch_get_values(self.name, [str(r) for r in row_ids], self.time_at or "")

    @explained("TimeTable.write", rows_arg=0, waited=True)
    def write(self, rows, time_at) -> bool:
        """Write rows ([{id, value}, ...]) at one instant; True once the server has taken it.

        All rows share this instant (a row carrying its own is ignored by the server). It is not
        rounded here -- the server buckets it, by age: minute buckets within 3 days, hour within
        100 days, day beyond.
        """
        _client.upsert_time_rows(self.name, _to_rfc3339(time_at), rows)
        return True

    @explained("TimeTable.batch_write", waited=True)
    def batch_write(self, rows) -> bool:
        """Write points ([{id, time_at, value}, ...]) via S3, each carrying its own instant.

        That is what makes this the backfill path: one call can cover any time range. Use it when
        there are many points (more than one gRPC message can hold); for a handful sharing one
        instant write() is more direct.

        Each row must carry exactly the three fixed columns and no others, all non-null; time_at
        takes the usual spellings ('2026-08-27T10:00:00Z', '2026-08-27 10:00:00', a datetime) and,
        as everywhere else, is not rounded here -- the server buckets it by age and, within one
        bucket, keeps the point with the largest time_at. So backfilling old history at minute
        resolution keeps one point per hour or per day, not per minute.

        Size one job at around a million points (cap yourself at two): the server holds a whole
        time payload in memory -- it has to align, dedup and compact the batch against itself
        before any of it can be written -- so the real ceiling is worker memory, not the 5 GiB an
        S3 upload allows. Split **on id boundaries**, never mid-id: compaction only ever happens
        within one job, and the worker runs several jobs of one table in parallel.

        **True means the job was submitted, not that the data is stored**, and a rejected job
        records no reason anywhere.

        rows may be a generator, and is streamed rather than materialised: a backfill sized at a
        million points should not have to hold them all twice. The fixed three-column schema is
        checked point by point on the way out.
        """
        _client.batch_upsert_time_rows(self.name, rows)
        return True

    @property
    def meta(self):
        """Like NormalTable.meta and the block tables' meta, the meta service is hidden from users.

        If the metadata really is needed, go through
        `blockdb._grpc_client.blockdb.get_time_table(name)` (an internal advanced interface, not a
        user API).
        """
        raise NotImplementedError(
            "TimeTable.meta is not exposed to users; "
            "use blockdb._grpc_client.blockdb.get_time_table(name) instead."
        )
