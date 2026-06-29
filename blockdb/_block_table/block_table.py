"""L2 BlockTable — blockDB block-level table.

薄包装：delegate 到 `grpc_client.blockdb`。
"""

from blockdb._grpc_client import blockdb as _client


class BlockTable:
    def __init__(self, name: str):
        self.name = name

    def __repr__(self):
        return f"BlockTable({self.name!r})"

    def get_state(self, state_id, current_block=None):
        return _client.get_state(self.name, state_id, current_block)

    def get_event(self, event_id, current_block=None):
        return _client.get_event(self.name, event_id, current_block)

    def get_block_rows(self, block):
        return _client.get_block_rows(self.name, block)

    def upsert_block(self, block, rows, sync: bool = False, condition=None):
        """写入/更新某个 block 的行。

        condition=(列名, "if_smaller"|"if_larger") 时走「条件 upsert」：行已存在时，
        仅当新值的该列比库里更小/更大才更新（行不存在则插入），可用于只增不减的
        余额/高度等单调写。该列不能是主键 id；整批共用同一 condition。
        """
        return _client.upsert_block(self.name, block, rows, sync, condition)

    def upsert_block_bundle(self, bundle, rows, sync: bool = False, condition=None):
        """按 bundle 批量写入/更新行。condition 语义同 upsert_block。"""
        return _client.upsert_block_bundle(self.name, bundle, rows, sync, condition)

    @property
    def meta(self):
        raise NotImplementedError("Phase 8 — Meta proto 未定稿")
