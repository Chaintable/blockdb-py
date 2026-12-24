"""The default deadline: unary calls only, never streams; an explicit timeout wins; factory
channels are left alone; backpressure retries still work.

Runs a real grpc server over UDS through connection._channel's real connect path.
"""

import os
import sys
import tempfile
import threading
import time
from concurrent import futures
from pathlib import Path

import grpc
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from google.protobuf import any_pb2  # noqa: E402

import blockdb._grpc_client  # noqa: E402,F401
import common_pb2  # noqa: E402
from google.rpc import status_pb2  # noqa: E402
import table_pb2  # noqa: E402
import table_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection, backpressure  # noqa: E402
from blockdb._grpc_client.blockdb import table as table_client  # noqa: E402

SLOW_S = 1.5


class _Read(table_pb2_grpc.TableReadServiceServicer):
    def GetRow(self, request, context):
        time.sleep(SLOW_S)
        return table_pb2.GetRowResponse()


class _Scan(table_pb2_grpc.TableScanServiceServicer):
    def Scan(self, request, context):
        for _ in range(3):   # ~1.5s in total, past the 1s default deadline set here
            time.sleep(SLOW_S / 3)
            yield table_pb2.ScanResponse()


class _Write(table_pb2_grpc.TableWriteServiceServicer):
    def __init__(self):
        self.calls = 0

    def UpsertRows(self, request, context):
        self.calls += 1
        if self.calls == 1:
            # blockDB tags its backlog with a BizError in the status details trailer
            detail = any_pb2.Any()
            detail.Pack(common_pb2.BizError(code=common_pb2.BIZ_ERROR_CODE_QUEUE_OVERLOAD))
            status = status_pb2.Status(code=grpc.StatusCode.RESOURCE_EXHAUSTED.value[0],
                                              message="async queue table memory limit exceeded",
                                              details=[detail])
            context.set_trailing_metadata(
                (("grpc-status-details-bin", status.SerializeToString()),))
            context.abort(grpc.StatusCode.RESOURCE_EXHAUSTED,
                          "async queue table memory limit exceeded")
        return table_pb2.UpsertRowsResponse(result=common_pb2.WriteResult(job_id="j1"))


@pytest.fixture
def server(monkeypatch):
    sock = os.path.join(tempfile.mkdtemp(), "p.sock")
    srv = grpc.server(futures.ThreadPoolExecutor(8))
    write = _Write()
    table_pb2_grpc.add_TableReadServiceServicer_to_server(_Read(), srv)
    table_pb2_grpc.add_TableScanServiceServicer_to_server(_Scan(), srv)
    table_pb2_grpc.add_TableWriteServiceServicer_to_server(write, srv)
    srv.add_insecure_port(f"unix:{sock}")
    srv.start()
    monkeypatch.setenv(connection._PROXY_ENV, sock)
    connection.set_channel_factory(None)   # clears the caches
    backpressure._reset_gates()
    yield write
    connection.set_channel_factory(None)
    srv.stop(0)


def test_default_deadline_is_300s_backstop(monkeypatch):
    monkeypatch.delenv(connection._RPC_TIMEOUT_ENV, raising=False)
    assert connection._rpc_timeout() == 300.0
    monkeypatch.setenv(connection._RPC_TIMEOUT_ENV, "0")
    assert connection._rpc_timeout() is None
    monkeypatch.setenv(connection._RPC_TIMEOUT_ENV, "junk")
    assert connection._rpc_timeout() == 300.0


def test_unary_hang_hits_the_deadline(server, monkeypatch):
    monkeypatch.setenv(connection._RPC_TIMEOUT_ENV, "0.5")
    with pytest.raises(grpc.RpcError) as ei:
        table_client.get_row("t", "x")
    assert ei.value.code() == grpc.StatusCode.DEADLINE_EXCEEDED


def test_unary_within_the_deadline_is_untouched(server, monkeypatch):
    monkeypatch.setenv(connection._RPC_TIMEOUT_ENV, "5")
    assert table_client.get_row("t", "x") is None


def test_zero_disables_it(server, monkeypatch):
    monkeypatch.setenv(connection._RPC_TIMEOUT_ENV, "0")
    assert table_client.get_row("t", "x") is None


def test_explicit_timeout_wins(server, monkeypatch):
    monkeypatch.setenv(connection._RPC_TIMEOUT_ENV, "0.5")
    stub = connection.get_stub("table_read", table_pb2_grpc.TableReadServiceStub)
    stub.GetRow(table_pb2.GetRowRequest(table_id="t"), timeout=5)


def test_stream_is_not_cut_off(server, monkeypatch):
    monkeypatch.setenv(connection._RPC_TIMEOUT_ENV, "1")
    assert table_client.scan("SELECT 1") == []


def test_backpressure_still_classified_through_interceptor(server, monkeypatch):
    monkeypatch.setenv(connection._RPC_TIMEOUT_ENV, "5")
    assert table_client.upsert_rows("t", [{"id": "a"}]) == "j1"
    assert server.calls == 2


def test_factory_channels_are_not_wrapped(monkeypatch):
    seen = []

    class FakeChannel:
        def unary_unary(self, method, *a, **k):
            def call(request, timeout=None, metadata=None, **kw):
                seen.append(timeout)
                return table_pb2.GetRowResponse()
            return call

    connection.set_channel_factory(lambda kind: FakeChannel())
    try:
        table_client.get_row("t", "x")
    finally:
        connection.set_channel_factory(None)
    assert seen == [None]
