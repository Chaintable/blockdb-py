"""Saying which call failed, and what to do about it, when the server says no.

grpc's own error, e.g.

    <_InactiveRpcError of RPC that terminated with:
        status = StatusCode.RESOURCE_EXHAUSTED
        details = "grpc: received message larger than max (18874117 vs. 16777216)"

names neither the API nor the table, nor whether it was the request or the answer that was
too big -- and a notebook that catches and prints `{e!r}` has no traceback to fill that in. So each
public method that reaches the server runs under `explained(...)`, which re-raises a failed RPC as
`BlockDBRpcError`: the same status, prefixed with `TimeTable.write on price.price.hood`, and for
the failures that have a known remedy, the remedy.

Only the message changes. `BlockDBRpcError` is a `grpc.RpcError` whose `code()` / `details()` /
`trailing_metadata()` are the original's, so code that catches `grpc.RpcError` and matches on the status (blockx-py does)
behaves exactly as before; the original stays reachable as `__cause__`.
"""

import functools
import re

import grpc

from blockdb._grpc_client import backpressure as _backpressure
from blockdb._grpc_client import connection as _connection
from blockdb.transport import ForwardedRpcError
import common_pb2


class BlockDBRpcError(grpc.RpcError):
    """A failed blockDB call, explained. `code()` / `details()` are the underlying RPC's."""

    def __init__(self, message: str, cause: grpc.RpcError):
        super().__init__(message)
        self.cause = cause

    def code(self):
        return self.cause.code()

    def details(self):
        return self.cause.details()

    def trailing_metadata(self):
        # Carries blockDB's BizError, so a wrapped error is classified like the original.
        return self.cause.trailing_metadata()

    @property
    def biz_code(self):
        """Numeric BlockDB business code, or None when the channel omits rich status."""
        return _backpressure._biz_code(self.cause)

    def __str__(self):
        return self.args[0]


class _ForwardedBlockDBRpcError(BlockDBRpcError, RuntimeError):
    """Preserve existing RuntimeError handlers for calls made through a host."""


def _rpc_error(message, cause):
    error_type = _ForwardedBlockDBRpcError if isinstance(cause, ForwardedRpcError) else BlockDBRpcError
    return error_type(message, cause)


# "larger than max (A vs. B)": A is the message, B the limit of whoever refused it. Go servers (the
# proxy, blockDB) say "grpc: received message larger than max", a Python server "SERVER: Received
# ...", and this process's own channel "CLIENT: Received ..." -- the last one is the only case where
# what was too big is the answer coming back rather than the request going out.
_TOO_LARGE = re.compile(r"larger than max \((\d+) vs\. (\d+)\)", re.IGNORECASE)
_THROTTLED = re.compile(r"throttled for (\S+) operation on service (\S+)", re.IGNORECASE)


def _mb(n: int) -> str:
    return f"{n / (1024 * 1024):.1f} MB"


def _count(rows):
    try:
        return len(rows)
    except TypeError:  # a generator: already consumed, and its length was never known
        return None


def _per_call(count, size: int, limit: int) -> str:
    """How many items one call can take, judged from how big this one was: 10% headroom, rounded
    down to two significant figures, since it is an estimate."""
    n = max(1, int(count * limit / size * 0.9))
    step = 10 ** max(0, len(str(n)) - 2)
    return f"{n // step * step:,}"


# What to do when a request is too big, by API. `{per_call}` is filled in when the item count is
# known. A block write is the exception: each call replaces the whole block, so splitting its rows
# over several calls would keep only the last part.
#
# For the two upserts, splitting comes first: it is what a live writer should do. batch_write()
# is only offered for a backfill or bulk load -- it is an asynchronous job, so data written through
# it lands minutes later and its success is not reported back, which a live writer cannot take.
_BULK = ("For a backfill or bulk load (not live writes), batch_write() uploads through S3 and has "
         "no such limit.")
_SPLIT_ADVICE = {
    "NormalTable.write": "For live writes, split rows over several write() calls{per_call}. "
                         + _BULK,
    "TimeTable.write": "For live writes, split rows over several write() calls{per_call}; they can "
                       "share the same time_at. " + _BULK,
    "EventTable.write": "Each write() replaces the whole block, so one block's rows cannot be "
                        "split over several calls; make the rows smaller (fewer or shorter "
                        "columns).",
    "NormalTable.delete": "Split the ids over several delete() calls{per_call}.",
}
_SPLIT_ADVICE["StateTable.write"] = _SPLIT_ADVICE["EventTable.write"]
_GENERIC_SPLIT = "Send fewer ids per call{per_call}."


def _too_large(api: str, err, count):
    m = _TOO_LARGE.search(err.details() or "")
    if m is None:
        return None
    size, limit = int(m.group(1)), int(m.group(2))
    noun = "rows" if api.endswith("write") else "ids"
    what = f" ({count:,} {noun})" if count else ""
    if "client:" in (err.details() or "").lower():
        return (f"the answer is {_mb(size)}, over the {_mb(limit)} this client accepts in one "
                f"message. Ask for less per call: fewer ids, a filter or a smaller limit, or "
                f"scan_iter() for a large read.")
    # A host and a server may use the same gRPC receive-limit message.
    if isinstance(err, ForwardedRpcError):
        return None
    advice = _SPLIT_ADVICE.get(api, _GENERIC_SPLIT)
    per_call = f" of at most ~{_per_call(count, size, limit)} {noun} each" if count else ""
    return (f"the request is {_mb(size)}{what}, over the {_mb(limit)} one call can carry. "
            + advice.format(per_call=per_call))


def _explain(api: str, err, count, waited: bool):
    """The plain-words reason and remedy for *err*, or None when there is nothing to add."""
    code = err.code()
    details = err.details() or ""
    forwarded = isinstance(err, ForwardedRpcError)
    if code == grpc.StatusCode.RESOURCE_EXHAUSTED:
        biz = _backpressure._biz_code(err)
        if biz == common_pb2.BIZ_ERROR_CODE_WRITE_REQUEST_TOO_LARGE:
            advice = _SPLIT_ADVICE.get(api, "Reduce the size of this write.")
            return ("this write cannot fit even in an empty server queue. "
                    + advice.format(per_call=""))
        if biz is None:
            reason = _too_large(api, err, count)
            if reason:
                return reason
            m = _THROTTLED.search(details)
            if m:
                return (f"this account has used up its allowance of {m.group(1)} calls on "
                        f"{m.group(2)} for now. The SDK does not wait this out; call less often, or "
                        f"retry later.")
    signal = _backpressure.classify(err)
    name = signal.name if signal else None
    if name == _backpressure._PROXY_RATE_LIMIT.name:
        reason = "the proxy allows each API 100 calls per second per instance and turned this one away"
        if waited and not forwarded:
            reason += (f"; the SDK retried until its wait budget ran out ({signal.budget_env}, "
                       f"default {signal.default_budget_s:.0f}s, 0 = wait forever)")
        return reason + ". Make fewer, larger calls (get_many over get) or use fewer threads."
    if name == _backpressure._WRITE_QUEUE_FULL.name:
        if forwarded:
            return "the server's write queue for this table is full."
        return ("the server's write queue for this table stayed full until the SDK's wait budget "
                f"ran out ({signal.budget_env}, default {signal.default_budget_s:.0f}s, 0 = wait "
                "forever). Nothing was written. Write this table from fewer threads at once; "
                "for a backfill or bulk load (not live writes), batch_write() does not go "
                "through this queue.")
    if code == grpc.StatusCode.DEADLINE_EXCEEDED and not forwarded:
        timeout = _connection._rpc_timeout()
        limit = f"{timeout:.0f}s" if timeout else "the deadline"
        return (f"no answer within {limit} ({_connection._RPC_TIMEOUT_ENV}, default "
                f"{_connection._DEFAULT_RPC_TIMEOUT_S:.0f}s). A write may still have been "
                f"applied.")
    return None


def _wrap(api: str, table, err, count=None, waited: bool = False) -> BlockDBRpcError:
    code = err.code()
    status = f"{code.name if code else 'UNKNOWN'}: {err.details() or ''}".rstrip(": ")
    where = f"{api} on {table}" if table else api
    reason = _explain(api, err, count, waited)
    if reason:
        return _rpc_error(f"{where} failed: {reason} [{status}]", err)
    return _rpc_error(f"{where} failed: {status}", err)


def _table_of(obj):
    return getattr(obj, "name", None) or getattr(obj, "_table_id", None)


def explained(api: str, *, rows_arg: int = None, waited: bool = False):
    """Decorate a public method so a failed RPC names `api` and the table, with a remedy if known.

    api:      the name the user called it by; `{cls}` stands for the receiver's class, for a
              method that EventTable and StateTable share.
    rows_arg: position (after self) of the argument holding the rows/ids being sent, so a
              too-large request can say how many to send per call instead.
    waited:   the call goes through backpressure.call, so a rate-limit rejection has already been
              waited out for the whole budget by the time it gets here.
    """
    def decorate(fn):
        @functools.wraps(fn)
        def wrapper(self, *args, **kwargs):
            try:
                return fn(self, *args, **kwargs)
            except BlockDBRpcError:
                raise  # already explained by an inner public call
            except grpc.RpcError as err:
                count = _count(args[rows_arg]) if rows_arg is not None and len(args) > rows_arg else None
                name = api.format(cls=type(self).__name__)
                raise _wrap(name, _table_of(self), err, count, waited) from err
        return wrapper
    return decorate


def explained_iter(api: str):
    """`explained` for a method returning an iterator: the RPC fails while it is being consumed."""
    def decorate(fn):
        @functools.wraps(fn)
        def wrapper(self, *args, **kwargs):
            return _guard(api, _table_of(self), fn(self, *args, **kwargs))
        return wrapper
    return decorate


def _guard(api, table, it):
    try:
        yield from it
    except BlockDBRpcError:
        raise
    except grpc.RpcError as err:
        raise _wrap(api, table, err) from err
