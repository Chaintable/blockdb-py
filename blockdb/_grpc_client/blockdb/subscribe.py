"""Real 实现：SubscribeService 的 server-streaming 封装.

- subscribe_l2 → SubscribeService.Subscribe，yield BlockData 事件
- subscribe_l1 → server 当前未提供 L1 行级订阅，调用即抛 NotImplementedError

dev1 server 把订阅合并为 SubscribeService（见 proto/service.proto），消息体仍用
block_pb2.BlockSubscribeRequest / BlockSubscribeEvent。

Phase 1 不做重连和游标推进；异常直接冒出去，由上层 blockdb.Subscribe（Phase 2/3）
按需加重连与 start_at 推进。
"""

import blockdb._grpc_client as grpc_client  # noqa: F401

import block_pb2  # noqa: E402
import service_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client.blockdb.events import L2Event, BlockData  # noqa: E402


def subscribe_l1(tables, start_at=None):
    raise NotImplementedError("L1 row-level Subscribe not available on current blockDB server")


def subscribe_l2(tables, start_at=None):
    stub = service_pb2_grpc.SubscribeServiceStub(connection.block_subscribe_channel())
    req = block_pb2.BlockSubscribeRequest(table_ids=list(tables or []))
    if start_at is not None:
        req.start_timestamp = start_at
    for event in stub.Subscribe(req):
        yield L2Event(
            table_id=event.table_id,
            block=BlockData(
                id=event.block.block_id,
                height=event.block.height,
                timestamp=event.block.timestamp,
            ),
            created_at=event.created_at,
        )
