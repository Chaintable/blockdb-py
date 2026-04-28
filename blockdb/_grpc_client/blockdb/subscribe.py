"""Real 实现：L1SubscribeService / L2SubscribeService 的 server-streaming 封装.

两个函数 subscribe_l1 / subscribe_l2 都是生成器：连接 → stream → 按事件 yield
出 grpc_client 内部数据类（L1Event / L2Event + BlockData）。

Phase 1 不实现重连和游标推进——异常直接冒出去，由上层 blockdb.Subscribe（Phase 2/3）
加重连与 start_at 推进。
"""

import blockdb._grpc_client as grpc_client  # noqa: F401

import l1_pb2  # noqa: E402
import l1_pb2_grpc  # noqa: E402
import l2_pb2  # noqa: E402
import l2_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402
from blockdb._grpc_client.blockdb import _serde  # noqa: E402
from blockdb._grpc_client.blockdb.events import L1Event, L2Event, BlockData  # noqa: E402


def subscribe_l1(tables, start_at=None):
    stub = l1_pb2_grpc.L1SubscribeServiceStub(connection.blockdb_channel())
    req = l1_pb2.L1SubscribeRequest(
        table_ids=list(tables or []),
        start_timestamp=start_at or 0,
    )
    for event in stub.Subscribe(req):
        yield L1Event(
            table_id=event.table_id,
            rows=_serde.resultset_to_rows(event.rows),
            created_at=event.created_at,
        )


def subscribe_l2(tables, start_at=None):
    stub = l2_pb2_grpc.L2SubscribeServiceStub(connection.blockdb_channel())
    req = l2_pb2.L2SubscribeRequest(
        table_ids=list(tables or []),
        start_timestamp=start_at or 0,
    )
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
