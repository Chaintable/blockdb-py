"""Real implementation: a wrapper around BlockSubscribeService's server streaming.

- subscribe_l2 -> BlockSubscribeService.Subscribe, yielding BlockData events

The messages are block_pb2.BlockSubscribeRequest / BlockSubscribeEvent.

Reconnection and cursor advancement happen in blockdb.Subscribe above; this module only hands the
underlying call object out through `on_call` so another thread can `cancel()` a stream stuck in
recv (a gRPC call may be cancelled across threads, which is the only way to stop a blocked
iteration).
"""

import blockdb._grpc_client as grpc_client  # noqa: F401

import block_pb2  # noqa: E402
import block_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client.blockdb.events import L2Event, BlockData  # noqa: E402


def subscribe_l2(tables, start_at=None, on_call=None, lookback=None):
    """`start_at` and `lookback` are the two ways to name where to start and the server takes one
    of them, so at most one is sent -- start_at wins, being the resume cursor."""
    stub = connection.get_stub(
        "block_subscribe",
        block_pb2_grpc.BlockSubscribeServiceStub,
    )
    req = block_pb2.BlockSubscribeRequest(table_ids=list(tables or []))
    if start_at is not None:
        req.start_timestamp = start_at
    elif lookback is not None:
        req.lookback = lookback
    call = stub.Subscribe(req)
    if on_call is not None:
        on_call(call)   # handed to the caller to keep, for cancelling (see the module docstring)
    for event in call:
        yield L2Event(
            table_id=event.table_id,
            block=BlockData(
                id=event.block.block_id,
                height=event.block.height,
                timestamp=event.block.timestamp,
            ),
            created_at=event.created_at,
            kind=event.kind,
        )
