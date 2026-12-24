"""TimeTable.write waits out a full time write buffer instead of failing the caller.

The server keeps binary-id time rows in a per-table buffer and rejects the whole request with
RESOURCE_EXHAUSTED "time write buffer ... limit exceeded" when it is full, before keeping any row,
so retrying is safe. Runs a real grpc server over UDS through the real channel and TimeTable.
"""

import os
import sys
import tempfile
from concurrent import futures
from pathlib import Path

import grpc
import pytest
from google.rpc import error_details_pb2, status_pb2

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blockdb._grpc_client  # noqa: E402,F401
import common_pb2  # noqa: E402
import time_pb2  # noqa: E402
import time_pb2_grpc  # noqa: E402

from blockdb import TimeTable  # noqa: E402
from blockdb._errors import BlockDBRpcError  # noqa: E402
from blockdb._grpc_client import backpressure, connection  # noqa: E402


class _TimeWrite(time_pb2_grpc.TimeWriteServiceServicer):
    def __init__(self):
        self.rejections = []    # Legacy messages or (code, message, status trailer).
        self.requests = []

    def UpsertTimeRows(self, request, context):
        self.requests.append(request)
        if self.rejections:
            rejection = self.rejections.pop(0)
            if isinstance(rejection, str):
                context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED, rejection)
            code, message, payload = rejection
            context.set_trailing_metadata((("grpc-status-details-bin", payload),))
            context.abort(code, message)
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


def rejection(code, detail, message="changed wording"):
    status = status_pb2.Status(code=code.value[0], message=message)
    status.details.add().Pack(detail)
    return code, message, status.SerializeToString()


@pytest.mark.parametrize("code, detail", [
    (grpc.StatusCode.RESOURCE_EXHAUSTED, common_pb2.BizError(code=4)),
    (grpc.StatusCode.UNAVAILABLE, common_pb2.BizError(code=8)),
    (grpc.StatusCode.FAILED_PRECONDITION,
     error_details_pb2.ErrorInfo(domain="proxy", reason="INSTANCE_RATE_LIMITED")),
])
def test_retries_by_detail_with_changed_wording(server, code, detail):
    server.rejections = [rejection(code, detail)]
    TimeTable("price.price.base").write(ROWS, TIME_AT)
    assert len(server.requests) == 2
    assert server.requests[0] == server.requests[1]


@pytest.mark.parametrize("code, detail, advice", [
    (grpc.StatusCode.INVALID_ARGUMENT, common_pb2.BizError(code=9), "split rows"),
    (grpc.StatusCode.RESOURCE_EXHAUSTED,
     error_details_pb2.ErrorInfo(domain="proxy", reason="ACCOUNT_THROTTLED"), "account"),
])
def test_permanent_rejection_preserves_detail(server, code, detail, advice):
    server.rejections = [rejection(code, detail, "async queue memory limit exceeded")]
    with pytest.raises(BlockDBRpcError) as exc:
        TimeTable("price.price.base").write(ROWS, TIME_AT)
    assert len(server.requests) == 1
    assert advice in str(exc.value)
    assert backpressure.rpc_detail(exc.value) == detail


@pytest.mark.parametrize("error", [
    rejection(grpc.StatusCode.UNAVAILABLE, common_pb2.BizError(code=4)),
    rejection(grpc.StatusCode.RESOURCE_EXHAUSTED, common_pb2.BizError(code=99),
              "async queue memory limit exceeded"),
    rejection(grpc.StatusCode.FAILED_PRECONDITION,
              error_details_pb2.ErrorInfo(domain="other", reason="INSTANCE_RATE_LIMITED"),
              "rate limit exceeded"),
    (grpc.StatusCode.FAILED_PRECONDITION, "rate limit exceeded", b"\xff"),
])
def test_untrusted_detail_never_retries_by_message(server, error):
    server.rejections = [error]
    with pytest.raises(BlockDBRpcError):
        TimeTable("price.price.base").write(ROWS, TIME_AT)
    assert len(server.requests) == 1


def test_write_waits_out_a_full_table_buffer(server):
    server.rejections = ["time write buffer table memory limit exceeded"] * 2

    TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert len(server.requests) == 3
    assert all(r.table_id == "price.price.base" for r in server.requests)


def test_write_waits_out_a_full_process_buffer(server):
    server.rejections = ["time write buffer memory limit exceeded"]

    TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert len(server.requests) == 2


def test_a_draining_buffer_is_reported_at_once(server):
    """The server is shutting down; waiting on it would only delay the error."""
    server.rejections = ["time write buffer is draining"]

    with pytest.raises(BlockDBRpcError) as info:
        TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert info.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert len(server.requests) == 1


def test_a_buffer_that_stays_full_explains_the_budget(server, monkeypatch):
    monkeypatch.setenv("BLOCKDB_WRITE_QUEUE_WAIT_S", "0.3")
    server.rejections = ["time write buffer table memory limit exceeded"] * 1000

    with pytest.raises(BlockDBRpcError) as info:
        TimeTable("price.price.base").write(ROWS, TIME_AT)

    assert "write queue for this table stayed full" in str(info.value)
    assert "BLOCKDB_WRITE_QUEUE_WAIT_S" in str(info.value)
