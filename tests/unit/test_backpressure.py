"""backpressure: what is waited out, what is reported, and how the shared gate paces writers.

Local only (test/ is not tracked), same as the rest of this directory.
"""
import threading
import time

import grpc
import pytest
from google.protobuf import any_pb2

from blockdb._grpc_client import backpressure

import common_pb2  # noqa: E402  # importable once blockdb._grpc_client has run
from google.rpc import error_details_pb2, status_pb2  # noqa: E402

QUEUE_OVERLOAD = common_pb2.BIZ_ERROR_CODE_QUEUE_OVERLOAD


def biz_trailer(code, biz, details):
    """The grpc-status-details-bin trailer blockDB sends: a google.rpc.Status holding a BizError."""
    detail = any_pb2.Any()
    detail.Pack(common_pb2.BizError(code=biz))
    status = status_pb2.Status(code=code.value[0], message=details, details=[detail])
    return (("grpc-status-details-bin", status.SerializeToString()),)


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details, biz=None):
        self._code = code
        self._details = details
        self._trailer = biz_trailer(code, biz, details) if biz is not None else ()

    def code(self):
        return self._code

    def details(self):
        return self._details

    def trailing_metadata(self):
        return self._trailer


def rate_limited():
    return FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "rate limit exceeded")


def queue_full(detail="async queue table memory limit exceeded"):
    return FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, detail, biz=QUEUE_OVERLOAD)



@pytest.fixture(autouse=True)
def clean_gates():
    backpressure._reset_gates()
    yield
    backpressure._reset_gates()


@pytest.fixture
def fast(monkeypatch):
    """Same signals, milliseconds instead of seconds, so the waits are testable."""
    quick = tuple(s._replace(min_wait_s=0.002, max_wait_s=0.01) for s in backpressure._SIGNALS)
    monkeypatch.setattr(backpressure, "_SIGNALS", quick)
    return quick


# ---------- classification ----------

def test_recognises_each_signal():
    assert backpressure.classify(rate_limited()).name == "proxy rate limit"
    assert backpressure.classify(queue_full()).name == "server write queue"


@pytest.mark.parametrize("err", [
    # same code, permanent meaning -- a dead slot must never be retried for minutes
    FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "slot not in ALLOCATED state"),
    # the account's paid rate window is a usage decision, not this module's business: it stays
    # visible to the caller instead of being absorbed as pacing
    FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED,
                 "throttled for write operation on service blockdb_write"),
    # Only exact legacy backlog messages are trusted without a trailer.
    FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, "other async queue table memory limit exceeded"),
    # blockDB's other tags are real errors
    FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, "too big",
                 biz=common_pb2.BIZ_ERROR_CODE_INVALID_ARGUMENT),
    # capacity-shaped RESOURCE_EXHAUSTED from a backend, not a rate signal
    FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, "all candidates rejected"),
    FakeRpcError(grpc.StatusCode.INVALID_ARGUMENT, "row 0 column id: bad HASH"),
    ValueError("nope"),
])
def test_leaves_everything_else_alone(err):
    assert backpressure.classify(err) is None


@pytest.mark.parametrize("detail", [
    "async queue capacity limit exceeded",
    "async queue memory limit exceeded",
    "async queue table capacity limit exceeded",
    "async queue table memory limit exceeded",
    # binary-id time rows go to the time write buffer instead of the async queue
    "time write buffer memory limit exceeded",
    "time write buffer table memory limit exceeded",
])
def test_legacy_backlog_with_or_without_trailers(detail):
    assert backpressure.classify(queue_full(detail)) is backpressure._WRITE_QUEUE_FULL
    untagged = FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, detail)
    assert backpressure.classify(untagged) is backpressure._WRITE_QUEUE_FULL


def test_reads_the_tag_exactly_as_blockdb_sends_it():
    """The trailer of a real blockDB error, captured through the proxy (INVALID_ARGUMENT)."""
    captured = (b"\x08\x03\x12\x12invalid read query\x1a-\n'type.googleapis.com/blockdb.v1.BizError"
                b"\x12\x02\x08\x01")
    err = FakeRpcError(grpc.StatusCode.INVALID_ARGUMENT, "invalid read query")
    err._trailer = (("grpc-status-details-bin", captured),)
    assert backpressure._rpc_detail(err).code == common_pb2.BIZ_ERROR_CODE_INVALID_ARGUMENT


def test_legacy_channel_without_trailer_support():
    class NoTrailers(grpc.RpcError):
        def code(self):
            return grpc.StatusCode.RESOURCE_EXHAUSTED

        def details(self):
            return "async queue table memory limit exceeded"

    assert backpressure._rpc_detail(NoTrailers()) is None
    assert backpressure.classify(NoTrailers()) is backpressure._WRITE_QUEUE_FULL


@pytest.mark.parametrize("domain,reason,code,wait", [
    ("proxy", "INSTANCE_RATE_LIMITED", grpc.StatusCode.FAILED_PRECONDITION, True),
    ("proxy", "ACCOUNT_THROTTLED", grpc.StatusCode.RESOURCE_EXHAUSTED, False),
    ("proxy", "INSTANCE_RATE_LIMITED", grpc.StatusCode.RESOURCE_EXHAUSTED, False),
    ("other", "INSTANCE_RATE_LIMITED", grpc.StatusCode.FAILED_PRECONDITION, False),
    ("proxy", "UNKNOWN", grpc.StatusCode.FAILED_PRECONDITION, False),
])
def test_proxy_detail_overrides_wording(domain, reason, code, wait):
    err = FakeRpcError(code, "a new message" if wait else "rate limit exceeded")
    st = status_pb2.Status(code=code.value[0], message=err.details())
    st.details.add().Pack(error_details_pb2.ErrorInfo(reason=reason, domain=domain))
    err._trailer = (("grpc-status-details-bin", st.SerializeToString()),)
    assert backpressure.classify(err) is (backpressure._PROXY_RATE_LIMIT if wait else None)


def test_invalid_status_does_not_fall_back_to_the_message():
    err = queue_full()
    status = status_pb2.Status(code=err.code().value[0], message=err.details())
    status.details.add().Pack(common_pb2.WriteResult())
    err._trailer = (("grpc-status-details-bin", status.SerializeToString()),)
    assert backpressure.classify(err) is None
    status.details.add().Pack(common_pb2.BizError(code=4))
    err._trailer = (("grpc-status-details-bin", status.SerializeToString()),)
    assert backpressure.classify(err) is backpressure._WRITE_QUEUE_FULL
    status.details[1].value = b"\xff"
    err._trailer = (("grpc-status-details-bin", status.SerializeToString()),)
    assert backpressure.classify(err) is None
    err._trailer = biz_trailer(grpc.StatusCode.INVALID_ARGUMENT, 4, err.details())
    assert backpressure.classify(err) is None
    err._trailer = (("grpc-status-details-bin", b"\xff\xff\xff"),)
    assert backpressure.classify(err) is None


# ---------- retrying ----------

def test_waits_out_a_full_queue(fast):
    calls = []

    def fn():
        calls.append(1)
        if len(calls) < 4:
            raise queue_full()
        return "written"

    assert backpressure.call("UpsertTimeRows", fn, table_id="price.price.eth") == "written"
    assert len(calls) == 4


def test_waits_out_a_full_time_write_buffer(fast):
    calls = []

    def fn():
        calls.append(1)
        if len(calls) < 3:
            raise queue_full("time write buffer table memory limit exceeded")
        return "written"

    assert backpressure.call("UpsertTimeRows", fn, table_id="price.price.base") == "written"
    assert len(calls) == 3
    # the same per-table gate as the async queue, so every writer of this table slows down
    assert ("server write queue", "price.price.base") in backpressure._gates


def test_the_account_rate_window_is_not_absorbed(fast):
    """It shares a code with the queue signal but is a usage decision: report it, do not pace it."""
    calls = []

    def fn():
        calls.append(1)
        raise FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED,
                           "throttled for write operation on service blockdb_write")

    with pytest.raises(grpc.RpcError):
        backpressure.call("UpsertTimeRows", fn, table_id="price.price.eth")
    assert len(calls) == 1
    assert not backpressure._gates


def test_other_errors_propagate_immediately(fast):
    calls = []

    def fn():
        calls.append(1)
        raise FakeRpcError(grpc.StatusCode.INVALID_ARGUMENT, "row 0 column id: bad HASH")

    with pytest.raises(grpc.RpcError):
        backpressure.call("UpsertRows", fn, table_id="t.eth")
    assert len(calls) == 1


def test_budget_expiry_reraises_the_original(monkeypatch, fast):
    monkeypatch.setenv("BLOCKDB_WRITE_QUEUE_WAIT_S", "0.3")

    def fn():
        raise queue_full()

    start = time.monotonic()
    with pytest.raises(grpc.RpcError) as got:
        backpressure.call("UpsertTimeRows", fn, table_id="price.price.eth")
    assert got.value.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert "async queue" in got.value.details()
    assert 0.3 <= time.monotonic() - start < 3.0


def test_each_signal_has_its_own_budget(monkeypatch, fast):
    """A call bounced by the proxy and then by the queue is not charged one shared clock."""
    monkeypatch.setenv("BLOCKDB_RATE_LIMIT_WAIT_S", "0.05")
    monkeypatch.setenv("BLOCKDB_WRITE_QUEUE_WAIT_S", "0")  # forever
    calls = []
    start = time.monotonic()

    def fn():
        calls.append(1)
        if len(calls) == 1:
            raise rate_limited()
        if time.monotonic() - start < 0.15:
            raise queue_full()
        return "written"

    # The proxy's 0.05s budget is long gone by the time the queue lets go, and on one shared clock
    # that would end the call. The queue is waited out on its own budget, which here is unlimited.
    assert backpressure.call("UpsertRows", fn, table_id="t.eth") == "written"


def test_zero_budget_means_forever(monkeypatch, fast):
    monkeypatch.setenv("BLOCKDB_WRITE_QUEUE_WAIT_S", "0")
    calls = []

    def fn():
        calls.append(1)
        if len(calls) < 50:
            raise queue_full()
        return "written"

    assert backpressure.call("UpsertTimeRows", fn, table_id="t.eth") == "written"


def test_bad_env_falls_back_to_the_default():
    import os
    os.environ["BLOCKDB_WRITE_QUEUE_WAIT_S"] = "soon"
    try:
        assert (backpressure._wait_budget(backpressure._WRITE_QUEUE_FULL)
                == backpressure._WRITE_QUEUE_FULL.default_budget_s)
    finally:
        del os.environ["BLOCKDB_WRITE_QUEUE_WAIT_S"]


def test_the_old_rate_limit_env_still_applies(monkeypatch):
    monkeypatch.setenv("BLOCKDB_RATE_LIMIT_WAIT_S", "12")
    assert backpressure._wait_budget(backpressure._PROXY_RATE_LIMIT) == 12.0


# ---------- the gate ----------

def test_a_rejection_widens_the_gate_for_that_table_only(monkeypatch, fast):
    monkeypatch.setenv("BLOCKDB_WRITE_QUEUE_WAIT_S", "0.02")

    def fn():
        raise queue_full()

    with pytest.raises(grpc.RpcError):
        backpressure.call("UpsertTimeRows", fn, table_id="price.price.eth")

    assert backpressure._gates[("server write queue", "price.price.eth")] > 0
    # a different table is not slowed down by this one's backlog
    assert ("server write queue", "other.table.eth") not in backpressure._gates


def test_the_gate_doubles_up_to_its_ceiling(fast):
    key = ("server write queue", "t.eth")
    sig = next(s for s in backpressure._SIGNALS if s.name == "server write queue")
    for _ in range(20):
        backpressure._widen(sig, "UpsertRows", "t.eth")
    assert backpressure._gates[key] == sig.max_wait_s


def test_success_decays_the_gate_to_nothing(fast):
    sig = next(s for s in backpressure._SIGNALS if s.name == "server write queue")
    for _ in range(20):
        backpressure._widen(sig, "UpsertRows", "t.eth")
    for _ in range(20):
        backpressure._relax("UpsertRows", "t.eth")
    assert ("server write queue", "t.eth") not in backpressure._gates


def test_the_gate_is_shared_across_threads(monkeypatch):
    """One thread hitting the backlog must slow the others down before they even send."""
    slow = tuple(s._replace(min_wait_s=0.2, max_wait_s=0.2) for s in backpressure._SIGNALS)
    monkeypatch.setattr(backpressure, "_SIGNALS", slow)
    monkeypatch.setenv("BLOCKDB_WRITE_QUEUE_WAIT_S", "0.01")  # give up straight away

    def rejected():
        raise queue_full()

    with pytest.raises(grpc.RpcError):
        backpressure.call("UpsertTimeRows", rejected, table_id="price.price.eth")

    # A second thread, which has never been rejected itself, now waits before sending.
    sent_at = []

    def writer():
        backpressure.call("UpsertTimeRows", lambda: sent_at.append(time.monotonic()),
                          table_id="price.price.eth")

    start = time.monotonic()
    threads = [threading.Thread(target=writer) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    assert len(sent_at) == 4
    # full jitter over a 0.2s gate: nobody is guaranteed to wait, but they cannot all go at once
    assert max(sent_at) - start > 0.01


def test_reads_are_not_keyed_on_a_table(monkeypatch, fast):
    """Read RPCs pass no table_id; their gate is the RPC, which is how the proxy limits them."""
    monkeypatch.setenv("BLOCKDB_RATE_LIMIT_WAIT_S", "0.02")

    def fn():
        raise rate_limited()

    with pytest.raises(grpc.RpcError):
        backpressure.call("BatchGetRows", fn)
    assert ("proxy rate limit", "BatchGetRows") in backpressure._gates


def test_a_cleared_gate_ends_the_wait_early(monkeypatch):
    """A thread already asleep against a 2s gate must not keep sleeping once the backlog lifts."""
    monkeypatch.setattr(backpressure.random, "uniform", lambda a, b: b)  # no jitter: wait it all
    backpressure._gates[("server write queue", "t.eth")] = 2.0
    finished = []

    def waiter():
        backpressure._wait_out_gate("UpsertRows", "t.eth")
        finished.append(time.monotonic())

    start = time.monotonic()
    t = threading.Thread(target=waiter)
    t.start()
    time.sleep(0.3)
    backpressure._reset_gates()          # another thread got a write through
    t.join(timeout=5)

    assert finished, "the waiter never returned"
    assert finished[0] - start < 1.0, finished[0] - start


def test_a_standing_gate_is_waited_out_in_full(monkeypatch):
    monkeypatch.setattr(backpressure.random, "uniform", lambda a, b: b)
    backpressure._gates[("server write queue", "t.eth")] = 0.6

    start = time.monotonic()
    backpressure._wait_out_gate("UpsertRows", "t.eth")
    assert time.monotonic() - start >= 0.6


def test_an_uncongested_call_pays_nothing(fast):
    start = time.monotonic()
    assert backpressure.call("UpsertRows", lambda: "ok", table_id="t.eth") == "ok"
    assert time.monotonic() - start < 0.05
    assert not backpressure._gates
