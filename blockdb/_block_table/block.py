"""Block — L2 对外数据单位（Subscribe / Aligned yield 的类型）.

字段和 grpc_client 的 BlockData 一致（id / height / timestamp），
但属于 blockdb 对外类型，避免 grpc 层数据类穿透。
"""

from dataclasses import dataclass


@dataclass
class Block:
    id: str
    height: int
    timestamp: str

    def __post_init__(self):
        # timestamp 现在统一是 RFC3339 字符串（服务端 Block.timestamp 已是 string，
        # scan/filter_rows 的 block_timestamp 也直接是字符串）。None 归一成空串。
        if self.timestamp is None:
            self.timestamp = ""
        if self.height is None:
            self.height = 0

    @classmethod
    def from_block_data(cls, data) -> "Block":
        """从 grpc_client.blockdb.events.BlockData（或其他 .id/.height/.timestamp duck type）构造。"""
        return cls(
            id=getattr(data, "id", "") or "",
            height=getattr(data, "height", 0) or 0,
            timestamp=getattr(data, "timestamp", "") or "",
        )
