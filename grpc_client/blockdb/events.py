"""grpc_client 层的事件数据类.

上层 blockdb.Subscribe（Phase 2/3）会再包装一层。这里是内部形态，
不依赖 blockdb 包（grpc_client 是下层，不应向上引用）。
"""

from dataclasses import dataclass, field
from typing import List


@dataclass
class BlockData:
    id: str
    height: int
    timestamp: int


@dataclass
class L1Event:
    table_id: str
    rows: List[dict] = field(default_factory=list)
    created_at: int = 0


@dataclass
class L2Event:
    table_id: str
    block: BlockData = None
    created_at: int = 0
