"""_errors: a failed RPC names the API and table, says what to do, and keeps its status."""
import grpc
import pytest
from google.protobuf import any_pb2

from blockdb import EventTable, NormalTable, StateTable, TimeTable, get_chain
from blockdb._errors import BlockDBRpcError
from blockdb._grpc_client import blockdb as client
from blockdb._grpc_client import backpressure
from blockdb.transport import ForwardedRpcError

import common_pb2  # noqa: E402  # importable once blockdb._grpc_client has run
import rpc_status_pb2  # noqa: E402


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details, biz=None):
        self._code = code
        self._details = details
        self._trailer = ()
        if biz is not None:
            detail = any_pb2.Any()
            detail.Pack(common_pb2.BizError(code=biz))
            status = rpc_status_pb2.RpcStatus(code=code.value[0], message=details, details=[detail])
            self._trailer = (("grpc-status-details-bin", status.SerializeToString()),)

    def code(self):
        return self._code

    def details(self):
        return self._details

    def trailing_metadata(self):
        return self._trailer


# The exact texts, as measured: the proxy (Go) refusing a request, and this process's own channel
# (grpcio 1.84) refusing an answer.
REQUEST_TOO_LARGE = "grpc: received message larger than max (18874117 vs. 16777216)"
ANSWER_TOO_LARGE = "Stream removed (CLIENT: Received message larger than max (70000000 vs. 67108864))"


def failing(monkeypatch, name, err):
    def fn(*args, **kwargs):
        raise err
    monkeypatch.setattr(client, name, fn)


def raised(call):
    with pytest.raises(BlockDBRpcError) as info:
        call()
    return info.value


def exhausted(details):
    return FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, details)


# ---------- the case that prompted this ----------

def test_request_too_large_names_the_api_and_says_how_to_split(monkeypatch):
    original = exhausted(REQUEST_TOO_LARGE)
    failing(monkeypatch, "upsert_time_rows", original)
    rows = [{"id": str(i), "value": 1.0} for i in range(200_000)]

    err = raised(lambda: TimeTable("price.price.hood").write(rows, "2026-10-09T07:00:00Z"))

    msg = str(err)
    assert msg.startswith("TimeTable.write on price.price.hood failed: the request is 18.0 MB "
                          "(200,000 rows), over the 16.0 MB one call can carry.")
    assert "For live writes, split rows over several write() calls of at most ~160,000 rows " \
           "each; they can share the same time_at." in msg
    assert "For a backfill or bulk load (not live writes), batch_write()" in msg
    assert REQUEST_TOO_LARGE in msg          # the server's own words are kept
    assert msg in repr(err)                  # a notebook printing {e!r} sees all of it


def test_status_is_unchanged_for_callers_that_match_on_it(monkeypatch):
    original = exhausted(REQUEST_TOO_LARGE)
    failing(monkeypatch, "upsert_time_rows", original)

    err = raised(lambda: TimeTable("t").write([{"id": "a", "value": 1}], "2026-10-09T07:00:00Z"))

    assert isinstance(err, grpc.RpcError)
    assert not isinstance(err, RuntimeError)
    assert err.code() == grpc.StatusCode.RESOURCE_EXHAUSTED
    assert err.details() == REQUEST_TOO_LARGE
    assert err.__cause__ is original


def test_rows_from_a_generator_still_explained_without_a_count(monkeypatch):
    failing(monkeypatch, "upsert_rows", exhausted(REQUEST_TOO_LARGE))

    err = raised(lambda: NormalTable("t").write({"id": i} for i in range(3)))

    assert "the request is 18.0 MB, over the 16.0 MB" in str(err)
    assert "rows each" not in str(err)


@pytest.mark.parametrize("cls", [EventTable, StateTable])
def test_block_write_too_large_does_not_suggest_splitting(monkeypatch, cls):
    failing(monkeypatch, "upsert_block", exhausted(REQUEST_TOO_LARGE))

    err = raised(lambda: cls("t").write([{"id": 1}], "0xabc"))

    assert str(err).startswith(f"{cls.__name__}.write on t failed:")
    assert "cannot be split" in str(err)


def test_too_many_ids_says_send_fewer(monkeypatch):
    failing(monkeypatch, "delete_rows", exhausted(REQUEST_TOO_LARGE))

    err = raised(lambda: NormalTable("t").delete(list(range(1000))))

    assert "(1,000 ids)" in str(err)
    assert "several delete() calls of at most ~800 ids each" in str(err)


def test_answer_too_large_asks_for_less(monkeypatch):
    failing(monkeypatch, "batch_get_rows", exhausted(ANSWER_TOO_LARGE))

    err = raised(lambda: NormalTable("t").get_many(["a", "b"]))

    assert str(err).startswith("NormalTable.get_many on t failed: the answer is 66.8 MB, over "
                               "the 64.0 MB this client accepts")


# ---------- streaming reads fail while being consumed ----------

def test_scan_iter_is_explained_when_iterated(monkeypatch):
    calls = []

    def scan_iter(sql):
        calls.append(sql)
        yield {"id": 1}
        raise exhausted(ANSWER_TOO_LARGE)
    monkeypatch.setattr(client, "scan_iter", scan_iter)

    it = NormalTable("t").scan_iter()
    assert calls == []                       # still lazy: nothing sent until iterated
    assert next(it) == {"id": 1}
    err = raised(lambda: next(it))
    assert str(err).startswith("NormalTable.scan_iter on t failed: the answer is")


def test_nested_public_calls_are_explained_once(monkeypatch):
    failing(monkeypatch, "scan", FakeRpcError(grpc.StatusCode.NOT_FOUND, "table t not found"))

    err = raised(lambda: NormalTable("t").scan())

    assert str(err) == "NormalTable.scan on t failed: NOT_FOUND: table t not found"
    assert not isinstance(err.__cause__, BlockDBRpcError)


# ---------- the other failures with a known remedy ----------

def test_account_throttle(monkeypatch):
    failing(monkeypatch, "get_value",
            exhausted("throttled for read operation on service blockdb"))

    err = raised(lambda: TimeTable("t").get("a"))

    assert "this account has used up its allowance of read calls on blockdb" in str(err)


def test_rate_limit_after_waiting_names_the_budget(monkeypatch):
    failing(monkeypatch, "batch_get_values",
            FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "rate limit exceeded"))

    err = raised(lambda: TimeTable("t").get_many(["a"]))

    assert "100 calls per second" in str(err)
    assert "BLOCKDB_RATE_LIMIT_WAIT_S" in str(err)


def test_rate_limit_without_waiting_does_not_claim_a_wait(monkeypatch):
    failing(monkeypatch, "filter_rows",
            FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "rate limit exceeded"))

    err = raised(lambda: NormalTable("t").query(limit=10))

    assert str(err).startswith("NormalTable.query on t failed: the proxy allows each API 100")
    assert "WAIT_S" not in str(err)


@pytest.mark.parametrize("code, details, biz", [
    (grpc.StatusCode.FAILED_PRECONDITION, "rate limit exceeded", None),
    (grpc.StatusCode.DEADLINE_EXCEEDED, "upstream deadline", None),
    (grpc.StatusCode.RESOURCE_EXHAUSTED, "busy", common_pb2.BIZ_ERROR_CODE_QUEUE_OVERLOAD),
    (grpc.StatusCode.RESOURCE_EXHAUSTED, REQUEST_TOO_LARGE, None),
    (grpc.StatusCode.RESOURCE_EXHAUSTED, ANSWER_TOO_LARGE, None),
    (grpc.StatusCode.INTERNAL, "unexpected\x00错误", 1234),
])
def test_forwarded_status_preserves_the_rpc_without_guessing_transport_limits(monkeypatch, code, details, biz):
    status = rpc_status_pb2.RpcStatus(code=code.value[0], message=details)
    if biz is not None:
        status.details.add().Pack(common_pb2.BizError(code=biz))
    raw = status.SerializeToString()
    original = ForwardedRpcError.from_status(raw)
    failing(monkeypatch, "batch_get_rows", original)

    err = raised(lambda: NormalTable("t").get_many(["a"]))

    assert f"{code.name}: {details}" in str(err)
    assert "wait budget" not in str(err) and "no answer within" not in str(err)
    assert "BLOCKDB_" not in str(err) and "the request is" not in str(err)
    if biz == common_pb2.BIZ_ERROR_CODE_QUEUE_OVERLOAD:
        assert "write queue" in str(err)
    if details == ANSWER_TOO_LARGE:
        assert "the answer is" in str(err)
    assert isinstance(err, RuntimeError)
    metadata = (("grpc-status-details-bin", raw),) if biz is not None else ()
    assert err.trailing_metadata() == metadata
    assert (err.code(), err.details(), err.biz_code) == (code, details, biz)
    assert err.__cause__ is original


def test_forwarded_chain_not_found_keeps_the_registry_hint(monkeypatch):
    status = rpc_status_pb2.RpcStatus(code=grpc.StatusCode.NOT_FOUND.value[0], message="missing")
    failing(monkeypatch, "get_chain", ForwardedRpcError.from_status(status.SerializeToString()))
    err = raised(lambda: get_chain("unknown"))
    assert isinstance(err, RuntimeError)
    assert "list_chains(None)" in str(err) and err.details() == "missing"


@pytest.mark.parametrize("raw", [
    None, {}, b"", b"\xff", b"\x12\x01\xff", rpc_status_pb2.RpcStatus(code=99).SerializeToString(),
])
def test_unusable_status_leaves_the_transport_error_intact(raw):
    assert ForwardedRpcError.from_status(raw) is None


def queue_overload(details):
    return FakeRpcError(grpc.StatusCode.RESOURCE_EXHAUSTED, details,
                        biz=common_pb2.BIZ_ERROR_CODE_QUEUE_OVERLOAD)


def test_write_queue_full_after_waiting(monkeypatch):
    failing(monkeypatch, "upsert_rows", queue_overload("async queue table memory limit exceeded"))

    err = raised(lambda: NormalTable("t").write([{"id": 1}]))

    assert "write queue for this table stayed full" in str(err)
    assert "BLOCKDB_WRITE_QUEUE_WAIT_S" in str(err)


def test_deadline(monkeypatch):
    monkeypatch.setenv("BLOCKDB_RPC_TIMEOUT_S", "30")
    failing(monkeypatch, "get_consensus_height",
            FakeRpcError(grpc.StatusCode.DEADLINE_EXCEEDED, "Deadline Exceeded"))

    err = raised(lambda: EventTable("t").get_consensus_height())

    assert str(err).startswith("EventTable.get_consensus_height on t failed: no answer within 30s")


def test_time_write_buffer_full_after_waiting(monkeypatch):
    failing(monkeypatch, "upsert_time_rows",
            queue_overload("time write buffer table memory limit exceeded"))

    err = raised(lambda: TimeTable("t").write([{"id": "a", "value": 1}], "2026-10-09T07:00:00Z"))

    assert "write queue for this table stayed full" in str(err)
    assert "BLOCKDB_WRITE_QUEUE_WAIT_S" in str(err)


def test_a_wrapped_error_keeps_blockdbs_tag(monkeypatch):
    failing(monkeypatch, "upsert_rows", queue_overload("async queue table memory limit exceeded"))

    err = raised(lambda: NormalTable("t").write([{"id": 1}]))

    assert backpressure.classify(err) is backpressure._WRITE_QUEUE_FULL


def test_backpressure_still_recognises_a_wrapped_error(monkeypatch):
    failing(monkeypatch, "get_row",
            FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION, "rate limit exceeded"))

    err = raised(lambda: NormalTable("t").get("a"))

    assert backpressure.classify(err).name == "proxy rate limit"


# ---------- left alone ----------

def test_other_errors_only_gain_the_api_name(monkeypatch):
    failing(monkeypatch, "upsert_rows",
            FakeRpcError(grpc.StatusCode.PERMISSION_DENIED, "table t is only writable for space x"))

    err = raised(lambda: NormalTable("t").write([{"id": 1}]))

    assert str(err) == ("NormalTable.write on t failed: PERMISSION_DENIED: table t is only "
                        "writable for space x")


def test_non_rpc_errors_pass_through_untouched(monkeypatch):
    failing(monkeypatch, "upsert_rows", ValueError("bad row"))

    with pytest.raises(ValueError, match="^bad row$"):
        NormalTable("t").write([{"id": 1}])
