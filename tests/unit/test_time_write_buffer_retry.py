"""TimeTable.write waits out blockDB's write backlog, recognised by its BizError, not its wording.

The server keeps binary-id time rows in a per-table buffer and, when it is full, rejects the whole
request with RESOURCE_EXHAUSTED tagged BIZ_ERROR_CODE_QUEUE_OVERLOAD, before keeping any row, so
retrying is safe. The proxy's account window shares the code but carries no tag. Runs a real grpc
server over UDS through the real channel and TimeTable.
"""

import os
import sys
import tempfile
from concurrent import futures
from pathlib import Path

import grpc
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from google.protobuf import any_pb2  # noqa: E402

import blockdb._grpc_client  # noqa: E402,F401
import common_pb2  # noqa: E402
import rpc_status_pb2  # noqa: E402
import time_pb2  # noqa: E402
import time_pb2_grpc  # noqa: E402

from blockdb import TimeTable  # noqa: E402
from blockdb._errors import BlockDBRpcError  # noqa: E402
from blockdb._grpc_client import backpressure, connection  # noqa: E402

OVERLOAD = common_pb2.BIZ_ERROR_CODE_QUEUE_OVERLOAD


class _TimeWrite(time_pb2_grpc.TimeWriteServiceServicer):
    def __init__(self):
        self.rejections = []    # (details, biz or None) to answer with, one per call
        self.requests = []

    def UpsertTimeRows(self, request, context):
        self.requests.append(request)
        if self.rejections:
            details, biz = self.rejections.pop(0)
            if biz is not None:
                detail = any_pb2.Any()
                detail.Pack(common_pb2.BizError(code=biz))
                status = rpc_status_pb2.RpcStatus(
                    code=grpc.StatusCode.RESOURCE_EXHAUSTED.value[0], message=details,
                    details=[detail])
                context.set_trailing_metadata(
                    (("grpc-status-details-bin", status.SerializeToString()),))
            context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, details)
        return time_pb2.UpsertTimeRowsResponse(result=common_pb2.WriteResult(job_id="j1"))


@pytest.fixture
def server(monkeypatch):
    sock = os.path.join(tempfile.mkdtemp(), "p.sock")
    srv = grpc.server(futures.ThreadPoolExecutor(4))
    write = _TimeWrite()
    time_pb2_grpc.add_TimeWriteServiceServicer_to_server(write, srv)
    srv.add_insecure_port(f"unix:{sock}")
    srv.start()
    monkeypatch.setenv(connection._PROXY_ENV, sock)
    connection.set_channel_factory(None)   # clears the caches
    backpressure._reset_gates()
    yield write
    backpressure._reset_gates()
    connection.set_channel_factory(None)
    srv.stop(0)


ROWS = [{"id": "0x4200000000000000000000000000000000000006", "value": 1.5}]
TIME_AT = "2026-12-16T13:04:00Z"


def test_write_waits_out_a_full_table_buffer(server):
    server.rejections = [("time write buffer table memory limit exceeded", OVERLOAD)] * 2

    TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert len(server.requests) == 3
    assert all(r.table_id == "price.price.base" for r in server.requests)


def test_write_waits_out_a_draining_server(server):
    """blockDB tags a shutting-down buffer the same way and documents it as retriable."""
    server.rejections = [("time write buffer is draining", OVERLOAD)]

    TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert len(server.requests) == 2


def test_the_account_window_is_reported_at_once(server):
    """Same code, no tag: the proxy's own rejection, a usage decision the caller must see."""
    server.rejections = [("throttled for write operation on service blockdb_write", None)]

    with pytest.raises(BlockDBRpcError) as info:
        TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert info.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert len(server.requests) == 1


def test_a_buffer_that_stays_full_explains_the_budget(server, monkeypatch):
    monkeypatch.setenv("BLOCKDB_WRITE_QUEUE_WAIT_S", "0.3")
    server.rejections = [("time write buffer table memory limit exceeded", OVERLOAD)] * 1000

    with pytest.raises(BlockDBRpcError) as info:
        TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert "write queue for this table stayed full" in str(info.value)
    assert "BLOCKDB_WRITE_QUEUE_WAIT_S" in str(info.value)
