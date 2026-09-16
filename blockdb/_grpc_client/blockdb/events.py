"""Event data classes of the grpc_client layer.

blockdb.Subscribe above (Phase 2/3) wraps them once more. These are the internal shapes and do
not depend on the blockdb package (grpc_client is the lower layer and must not reference upwards).
"""

from dataclasses import dataclass

# BlockSubscribeEvent.kind. COMMITTED is 0, which is also what an event predating the field
# decodes to -- that is the point of the numbering, and why an unset kind is a committed block.
KIND_COMMITTED = 0
KIND_READABLE = 1


@dataclass
class BlockData:
    id: str
    height: int
    timestamp: str


@dataclass
class L2Event:
    table_id: str
    block: BlockData = None
    created_at: int = 0
    # Defaults to COMMITTED so events built without a kind (tests, mocks) keep meaning what
    # they used to.
    kind: int = KIND_COMMITTED
