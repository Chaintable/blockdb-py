"""Block — L2 对外数据单位（Subscribe / Aligned yield 的类型）.

字段和 grpc_client 的 BlockData 一致（id / height / timestamp），
但属于 blockdb 对外类型，避免 grpc 层数据类穿透。
"""

from dataclasses import dataclass


@dataclass
class Block:
    id: str
    height: int
    timestamp: int

    @classmethod
    def from_block_data(cls, data) -> "Block":
        """从 grpc_client.blockdb.events.BlockData（或其他 .id/.height/.timestamp duck type）构造。"""
        return cls(
            id=getattr(data, "id", "") or "",
            height=getattr(data, "height", 0) or 0,
            timestamp=getattr(data, "timestamp", 0) or 0,
        )
