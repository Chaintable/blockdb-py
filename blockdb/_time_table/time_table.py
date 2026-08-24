"""L2 TimeTable — blockDB time-level table.

A sibling of BlockTable: it describes an object's state sequence over physical time. A thin
wrapper delegating to `grpc_client.blockdb`; time_at is bucket-aligned here in one place (see
time_bucket).
"""

from blockdb._grpc_client import blockdb as _client
from blockdb._time_table.time_bucket import align_time_at


class TimeTable:
    def __init__(self, name: str):
        self.name = name

    def __repr__(self):
        return f"TimeTable({self.name!r})"

    def get_value(self, row_id, time_at):
        """Look up row_id's state value in the bucket time_at belongs to; returns a dict or None."""
        return _client.get_value(self.name, str(row_id), align_time_at(time_at))

    def upsert_time_rows(self, time_at, rows, sync: bool = False):
        """Bulk write rows ([{id, value}, ...]) into the bucket time_at belongs to; returns a job_id."""
        return _client.upsert_time_rows(self.name, align_time_at(time_at), rows, sync)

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
