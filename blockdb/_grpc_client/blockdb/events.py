"""Event data classes of the grpc_client layer.

blockdb.Subscribe above (Phase 2/3) wraps them once more. These are the internal shapes and do
not depend on the blockdb package (grpc_client is the lower layer and must not reference upwards).
"""

from dataclasses import dataclass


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
