"""TimeTable.write waits out blockDB's write backlog, recognised by its BizError, not its wording.

The server keeps binary-id time rows in a per-table buffer and, when it is full, rejects the whole
request with RESOURCE_EXHAUSTED tagged BIZ_ERROR_CODE_QUEUE_OVERLOAD, before keeping any row, so
retrying is safe. Older proxies use the same status for account limits without a tag. Runs a real grpc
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
from google.rpc import status_pb2  # noqa: E402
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
            code = {8: grpc.StatusCode.UNAVAILABLE, 9: grpc.StatusCode.INVALID_ARGUMENT}.get(
                biz, grpc.StatusCode.RESOURCE_EXHAUSTED)
            if biz is not None:
                detail = any_pb2.Any()
                detail.Pack(common_pb2.BizError(code=biz))
                status = status_pb2.Status(
                    code=code.value[0], message=details,
                    details=[detail])
                context.set_trailing_metadata(
                    (("grpc-status-details-bin", status.SerializeToString()),))
            context.abort(code, details)
        return time_pb2.UpsertTimeRowsResponse(result=common_pb2.WriteResult(job_id="j1"))


@pytest.fixture
def server(monkeypatch, request):
    directory = tempfile.TemporaryDirectory()
    request.addfinalizer(directory.cleanup)
    sock = os.path.join(directory.name, "p.sock")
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
    srv.stop(0).wait()


ROWS = [{"id": "0x4200000000000000000000000000000000000006", "value": 1.5}]
TIME_AT = "2026-12-16T13:04:00Z"


def test_write_waits_out_a_full_table_buffer(server):
    server.rejections = [("time write buffer table memory limit exceeded", OVERLOAD)] * 2

    TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert len(server.requests) == 3
    assert all(r.table_id == "price.price.base" for r in server.requests)


@pytest.mark.parametrize("failure", [("backlog", 4), ("unavailable", 8), ("time write buffer memory limit exceeded", None)])
def test_overload_retries_with_changed_wording_or_a_legacy_channel(server, failure):
    server.rejections = [failure]

    TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert len(server.requests) == 2
    assert server.requests[0] == server.requests[1]


@pytest.mark.parametrize("biz_code,code", [
    (9, grpc.StatusCode.INVALID_ARGUMENT), (1234, grpc.StatusCode.RESOURCE_EXHAUSTED),
])
def test_non_retryable_id_overrides_legacy_message(server, biz_code, code):
    message = "time write buffer table memory limit exceeded"
    server.rejections = [(message, biz_code)]

    with pytest.raises(BlockDBRpcError) as info:
        TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert len(server.requests) == 1
    assert not backpressure._gates
    assert info.value.code() == code
    assert backpressure._rpc_detail(info.value).code == biz_code
    assert info.value.details() == message
    assert "wait budget" not in str(info.value)
    if biz_code == 9:
        assert "split rows" in str(info.value)


@pytest.mark.parametrize("message", [
    "async queue is draining", "async queue is closed", "time write buffer is draining",
])
@pytest.mark.parametrize("biz_code", [None, OVERLOAD])
def test_legacy_shutdown_is_reported_at_once(server, message, biz_code):
    server.rejections = [(message, biz_code)]

    with pytest.raises(BlockDBRpcError) as info:
        TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert len(server.requests) == 1
    assert getattr(backpressure._rpc_detail(info.value), "code", None) == biz_code
    assert info.value.details() == message


def test_the_account_window_is_reported_at_once(server):
    """Same code, no tag: the proxy's own rejection, a usage decision the caller must see."""
    server.rejections = [("throttled for write operation on service blockdb_write", None)]

    with pytest.raises(BlockDBRpcError) as info:
        TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert info.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert backpressure._rpc_detail(info.value) is None
    assert len(server.requests) == 1


@pytest.mark.parametrize("biz_code", [None, OVERLOAD])
def test_a_buffer_that_stays_full_explains_the_budget(server, monkeypatch, biz_code):
    monkeypatch.setenv("BLOCKDB_WRITE_QUEUE_WAIT_S", "0.3")
    server.rejections = [("time write buffer table memory limit exceeded", biz_code)] * 1000

    with pytest.raises(BlockDBRpcError) as info:
        TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert getattr(backpressure._rpc_detail(info.value), "code", None) == biz_code
    assert "write queue for this table stayed full" in str(info.value)
    assert "BLOCKDB_WRITE_QUEUE_WAIT_S" in str(info.value)
