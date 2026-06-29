"""L2 Subscribe — 订阅 L2 block 事件，对外 yield `(table_id, Block)` 元组.

用户典型用法：
    # 单表
    sub = Subscribe(tables=[t])
    for _, block in sub.listen():
        ...

    # 多表：一般交给 Aligned 做对齐，用户不直接消费 sub
    sub = Subscribe(tables=[t1, t2, t3])
    aligned = Aligned(sub, loose_align=[...], strict_align=[...])
    for block in aligned.listen():
        ...

设计：yield `(table_id, block)` 而非裸 `Block`，因为多表场景需要 table_id
做对齐判断；`created_at` 作为重连游标是 Subscribe 内部状态，不对外 yield。
"""

from blockdb._grpc_client import blockdb as _client
from blockdb._block_table.block import Block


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
                for ev in _client.subscribe_l2(table_ids, start):
                    if ev.created_at:
                        start = ev.created_at
                    yield ev.table_id, Block.from_block_data(ev.block)
                return
            except Exception:
                continue
