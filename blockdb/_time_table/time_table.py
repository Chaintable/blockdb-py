"""L2 TimeTable — blockDB time-level table.

与 BlockTable 并列：描述某个对象随物理时间变化的状态序列。薄包装，delegate
到 `grpc_client.blockdb`；time_at 在这里统一做时间桶对齐（见 time_bucket）。
"""

from blockdb._grpc_client import blockdb as _client
from blockdb._time_table.time_bucket import align_time_at


class TimeTable:
    def __init__(self, name: str):
        self.name = name

    def __repr__(self):
        return f"TimeTable({self.name!r})"

    def get_value(self, row_id, time_at):
        """查询 row_id 在 time_at 所属时间桶时的状态值，返回 dict 或 None。"""
        return _client.get_value(self.name, str(row_id), align_time_at(time_at))

    def upsert_time_rows(self, time_at, rows, sync: bool = False):
        """往 time_at 所属时间桶批量写入 rows（[{id, value}, ...]），返回 job_id。"""
        return _client.upsert_time_rows(self.name, align_time_at(time_at), rows, sync)

    @property
    def meta(self):
        """与 Table.meta / BlockTable.meta 一致，对用户隐藏 meta service。

        如确实需要拿元数据，请走 `blockdb._grpc_client.blockdb.get_time_table(name)`
        （内部进阶接口，非用户 API）。
        """
        raise NotImplementedError(
            "TimeTable.meta is not exposed to users; "
            "use blockdb._grpc_client.blockdb.get_time_table(name) instead."
        )
