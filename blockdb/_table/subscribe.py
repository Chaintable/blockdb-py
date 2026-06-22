"""L1 Subscribe — 订阅 L1 行事件，对外 yield `RowEvent`。

设计：
- `RowEvent` 是 blockdb 层对外类型，独立于 grpc_client 的 `L1Event`（分层，
  避免 grpc 层数据类穿透到用户 API）。
- `.listen()` 是无限生成器：多表聚合（单次 subscribe_l1 已由 grpc 层做）
  + 简单重连（stream 异常→用最新 `created_at` 作为新 start_at 重建）。
  stream 正常结束（例如 mock close）则退出 listen。

和 `blockdb._block_table.Subscribe` 同名，但语义不同：
- L1 Subscribe：yield `RowEvent`（行变更）
- L2 Subscribe：yield `Block`（块生成）
"""

from dataclasses import dataclass, field
from typing import List

from blockdb._grpc_client import blockdb as _client


@dataclass
class RowEvent:
    table_id: str
    rows: List[dict] = field(default_factory=list)
    created_at: int = 0


class Subscribe:
    def __init__(self, tables=None, start_at=None):
        self.tables = tables or []
        self.start_at = start_at

    def _table_ids(self):
        return [getattr(t, "name", t) for t in self.tables]

    def listen(self):
        start = self.start_at
        table_ids = self._table_ids()
        while True:
            try:
                for ev in _client.subscribe_l1(table_ids, start):
                    evt = RowEvent(
                        table_id=ev.table_id,
                        rows=list(ev.rows),
                        created_at=ev.created_at,
                    )
                    if ev.created_at:
                        start = ev.created_at
                    yield evt
                return
            except Exception:
                continue
