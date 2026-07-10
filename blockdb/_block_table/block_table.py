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

    def upsert_block(self, block, rows, sync: bool = False):
        """写入/更新某个 block 的行。"""
        return _client.upsert_block(self.name, block, rows, sync)

    def upsert_block_bundle(self, bundle, rows, sync: bool = False):
        """按 bundle 批量写入/更新行。"""
        return _client.upsert_block_bundle(self.name, bundle, rows, sync)

    @property
    def meta(self):
        raise NotImplementedError("Phase 8 — Meta proto 未定稿")
