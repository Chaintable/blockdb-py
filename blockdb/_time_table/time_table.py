"""L2 TimeTable — blockDB time-level table.

A sibling of BlockTable: it describes an object's state sequence over physical time. A thin
wrapper delegating to `grpc_client.blockdb`; time_at is only normalised to RFC3339 here, never
rounded -- bucketing is entirely the server's business.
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
