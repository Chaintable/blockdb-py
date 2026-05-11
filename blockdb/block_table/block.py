"""Block — L2 对外数据单位（Subscribe / Aligned yield 的类型）.

字段和 grpc_client 的 BlockData 一致（id / height / timestamp），
但属于 blockdb 对外类型，避免 grpc 层数据类穿透。
"""

import datetime as _dt
from dataclasses import dataclass


@dataclass
class Block:
    id: str
    height: int
    timestamp: int

    def __post_init__(self):
        # blockdb scan/filter_rows 返回的 block_timestamp 是 datetime；让用户能直接
        # `Block(timestamp=row["block_timestamp"])`，这里强制转 epoch int。
        if isinstance(self.timestamp, _dt.datetime):
            self.timestamp = int(self.timestamp.timestamp())
        elif self.timestamp is None:
            self.timestamp = 0
        if self.height is None:
            self.height = 0

    @classmethod
    def from_block_data(cls, data) -> "Block":
        """从 grpc_client.blockdb.events.BlockData（或其他 .id/.height/.timestamp duck type）构造。"""
        return cls(
            id=getattr(data, "id", "") or "",
            height=getattr(data, "height", 0) or 0,
            timestamp=getattr(data, "timestamp", 0) or 0,
        )
