"""Real 实现：BlockSubscribeService 的 server-streaming 封装.

- subscribe_l2 → BlockSubscribeService.Subscribe，yield BlockData 事件

消息体用 block_pb2.BlockSubscribeRequest / BlockSubscribeEvent。

重连和游标推进在上层 blockdb.Subscribe 里做；这里只负责把底层 call 对象通过
`on_call` 交出去，好让别的线程能 `cancel()` 掉一个正卡在 recv 上的流
（gRPC 的 call 允许跨线程 cancel，这是唯一能叫停阻塞迭代的办法）。
"""

import blockdb._grpc_client as grpc_client  # noqa: F401

import block_pb2  # noqa: E402
import block_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client.blockdb.events import L2Event, BlockData  # noqa: E402


def subscribe_l2(tables, start_at=None, on_call=None):
    stub = connection.get_stub(
        "block_subscribe",
        block_pb2_grpc.BlockSubscribeServiceStub,
    )
    req = block_pb2.BlockSubscribeRequest(table_ids=list(tables or []))
    if start_at is not None:
        req.start_timestamp = start_at
    call = stub.Subscribe(req)
    if on_call is not None:
        on_call(call)   # 交给调用方保存，用于 cancel（见模块 docstring）
    for event in call:
        yield L2Event(
            table_id=event.table_id,
            block=BlockData(
                id=event.block.block_id,
                height=event.block.height,
                timestamp=event.block.timestamp,
            ),
            created_at=event.created_at,
        )
