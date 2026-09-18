"""WorldStateReadyEvent — what a subscription hands out.

`Subscribe.listen()` yields one of these per height, and it means: **as of this block, the world
state the subscription describes is ready** -- every table in `tables` has written that height,
and every table in `requires` has reached consensus at or above it.

    for event in sub.listen():
        process(event.block_id)

It carries the block's three identifying fields. `block_id` is the one to pass on: every read and
write anchors on the block id, and the server resolves the height and timestamp from it (they are
here to read, not to send back). The names match the columns a block table's rows carry, so a
field lifted off an event and a field read off a row are spelled the same.
"""

from dataclasses import dataclass


@dataclass
class WorldStateReadyEvent:
    block_id: str
    block_height: int
    block_timestamp: str

    def __post_init__(self):
        # block_timestamp is always an RFC3339 string (the server's Block.timestamp is already a
        # string, and block_timestamp from scan / find is a string too). None becomes "".
        if self.block_timestamp is None:
            self.block_timestamp = ""
        if self.block_height is None:
            self.block_height = 0

    @classmethod
    def from_block_data(cls, data) -> "WorldStateReadyEvent":
        """Build from grpc_client.blockdb.events.BlockData, whose fields are still the wire's
        id / height / timestamp."""
        return cls(
            block_id=getattr(data, "id", "") or "",
            block_height=getattr(data, "height", 0) or 0,
            block_timestamp=getattr(data, "timestamp", "") or "",
        )
