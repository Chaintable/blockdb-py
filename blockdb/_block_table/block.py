"""Block — the public L2 data unit (the type Subscribe / Aligned yield).

Its fields match grpc_client's BlockData (id / height / timestamp), but it is a blockdb public
type so that grpc-layer data classes do not leak through.
"""

from dataclasses import dataclass


@dataclass
class Block:
    id: str
    height: int
    timestamp: str

    def __post_init__(self):
        # timestamp is now always an RFC3339 string (the server's Block.timestamp is already a
        # string, and block_timestamp from scan/filter_rows is a string too). None becomes "".
        if self.timestamp is None:
            self.timestamp = ""
        if self.height is None:
            self.height = 0

    @classmethod
    def from_block_data(cls, data) -> "Block":
        """Build from grpc_client.blockdb.events.BlockData (or anything duck-typed with
        .id/.height/.timestamp)."""
        return cls(
            id=getattr(data, "id", "") or "",
            height=getattr(data, "height", 0) or 0,
            timestamp=getattr(data, "timestamp", "") or "",
        )
