"""Waiting out the two ways blockDB says "slow down".

Two rejections arrive on the write and batch-read RPCs, from two different layers, and both mean
the same thing: *the system is asking this caller to go slower right now*. Neither means the call
was malformed, and -- this is what makes waiting correct rather than merely convenient --
**neither wrote anything**. Both are decided before the request reaches the code that would have
done the work, so a retry is not a second write and not a duplicate job.

    1. The proxy's per-instance rate limit  FAILED_PRECONDITION + proxy INSTANCE_RATE_LIMITED
       100 requests/s per instance, per RPC, burst 1 (proxy/ingress/internal/blockdb/*.go). Rejected
       in the proxy before forwarding. Refills in 10ms, so this one clears while you blink.

    2. blockDB's write backlog            RESOURCE_EXHAUSTED + BizError QUEUE_OVERLOAD
       UpsertRows / UpsertTimeRows / UpsertBlock are asynchronous: the server parks the request in
       memory (the async queue, or for binary-id time rows the time write buffer) and a small pool
       of workers drains it into TiDB. Both are metered in bytes and **per table**, so the limit
       is a backlog signal -- the table is being written faster than it is being flushed.
       Draining takes seconds to minutes, not milliseconds, and the quota is shared by everyone
       writing that table, not just this instance. An unavailable queue (8) uses the same
       wait budget. A write too large for an empty queue (9) fails immediately.

**Never match on the code alone.** Every code here is shared with failures that are permanent:
RESOURCE_EXHAUSTED also carries the account's paid rate window ("throttled for <op> on service
<svc>") and a backend's capacity ("all candidates rejected"), FAILED_PRECONDITION also carries a
dead slot ("slot not in ALLOCATED state"). Retrying those for minutes would be much worse than
reporting them, so anything unrecognised propagates on the spot -- including the account's
window, which is a usage decision and not this module's business.

Use BizError for blockDB and ErrorInfo with domain "proxy" for proxy rejections. Only
unmarked errors and the old ambiguous QUEUE_OVERLOAD use legacy wording.

## Why a shared gate and not just a retry loop

A retry loop only slows down the thread that was rejected. But the write queue is a resource
*shared by every thread in the process* -- one table, one quota -- so if one writer is being
turned away, all of them are about to be. Left to retry individually they keep arriving at full
speed and the server spends its time parsing and rejecting requests it cannot accept, which is
not free: the whole payload, rows included, is deserialised before the limit is even looked at.

So rejections widen a `_gate` keyed on what actually backs up (the table for the queue, the RPC
for the proxy's limiter), every caller waits out the current gate *before* sending, and successes
decay it back to zero. That is plain AIMD: the fleet of writer threads settles at roughly the rate
the server is willing to take, without anyone having to configure a rate. Jitter keeps the threads
from re-colliding in lockstep -- they are, by construction, all waiting on the same thing at the
same moment.

## Giving up

Each signal has its own budget (env-overridable, `0` = wait forever) measured from the start of
the call. On expiry the original `grpc.RpcError` is re-raised, so callers matching on the status
code still see what they expect. The budgets are sized by how long the thing being waited on
plausibly takes to clear: milliseconds for the proxy limiter, minutes for a queue backlog. A
backlog that outlives the budget is no longer backpressure -- something on the server is stuck,
and reporting beats hanging.
"""

import os
import random
import sys
import threading
import time
from typing import NamedTuple, Optional, Tuple

import grpc
from google.protobuf.message import DecodeError
from google.rpc import error_details_pb2, status_pb2

import common_pb2  # noqa: E402  # importable once blockdb._grpc_client has run


class _Signal(NamedTuple):
    """One kind of "slow down", and how patient to be about it."""

    name: str
    min_wait_s: float       # first pause after a rejection; the gate doubles from here
    max_wait_s: float       # ceiling for that pause
    budget_env: str
    default_budget_s: float
    # True when the backed-up resource is one table's queue, so the gate is keyed on the table
    # instead of on the RPC: two tables congest independently, and the same table congests
    # together no matter which RPC is writing it.
    per_table: bool
    advice: str             # the one-line "what you can do about it" in the waiting notice


_PROXY_RATE_LIMIT = _Signal(
    name="proxy rate limit",
    # One refill interval is 10ms, so that is the shortest wait worth taking. The ceiling was
    # measured with 16 threads x 20 single-row upserts through the proxy: cap 0.2s = 75 rows/s at
    # 3.9 rejected calls per row, cap 0.5s = 65/s at 2.9, cap 1s = 60/s at 2.7. 0.5s is the knee.
    min_wait_s=0.01,
    max_wait_s=0.5,
    budget_env="BLOCKDB_RATE_LIMIT_WAIT_S",
    default_budget_s=300.0,
    per_table=False,
    advice="Nothing is broken and nothing was lost. To finish sooner, write in fewer, larger "
           "calls or run fewer threads at once.",
)

_WRITE_QUEUE_FULL = _Signal(
    name="server write queue",
    # A queue drains at the speed of a couple of workers writing TiDB, so sub-second retries are
    # pure waste here; start at a fifth of a second and allow pauses up to five. The budget is
    # minutes because the realistic caller is a long backfill, for which waiting out a backlog is
    # always cheaper than dying and starting the range again.
    min_wait_s=0.2,
    max_wait_s=5.0,
    budget_env="BLOCKDB_WRITE_QUEUE_WAIT_S",
    default_budget_s=600.0,
    per_table=True,
    advice="The rows were not written and will be retried. The server is draining this table's "
           "write queue; writing it from fewer threads at once is what makes this stop.",
)

_SIGNALS = (_PROXY_RATE_LIMIT, _WRITE_QUEUE_FULL)


_STATUS_DETAILS_KEY = "grpc-status-details-bin"
_LEGACY_SHUTDOWN = {
    "async queue is draining", "async queue is closed", "time write buffer is draining",
}
_LEGACY_OVERLOAD = {
    "async queue capacity limit exceeded",
    "async queue memory limit exceeded",
    "async queue table capacity limit exceeded",
    "async queue table memory limit exceeded",
    "time write buffer memory limit exceeded",
    "time write buffer table memory limit exceeded",
}


# A malformed or unknown detail must not enable legacy message-based retries.
_UNKNOWN_DETAIL = object()


def _rpc_detail(err):
    """Return a BlockDB or proxy detail. Only a missing trailer returns None."""
    try:
        metadata = err.trailing_metadata() or ()
    except (AttributeError, NotImplementedError):
        return None
    for key, value in metadata:
        if key != _STATUS_DETAILS_KEY:
            continue
        try:
            status = status_pb2.Status.FromString(value)
            if status.code != err.code().value[0] or status.message != err.details():
                return _UNKNOWN_DETAIL
            for detail in status.details:
                biz = common_pb2.BizError()
                if detail.Unpack(biz):
                    return biz
                info = error_details_pb2.ErrorInfo()
                if detail.Unpack(info) and info.domain == "proxy":
                    return info
        except (DecodeError, TypeError, ValueError):
            pass
        return _UNKNOWN_DETAIL
    return None


def classify(err) -> Optional[_Signal]:
    """Return a wait policy only for a known rejection before admission."""
    if not isinstance(err, grpc.RpcError):
        return None
    proxy, queue = _SIGNALS
    code = err.code()
    detail = _rpc_detail(err)
    if isinstance(detail, common_pb2.BizError):
        if code == grpc.StatusCode.UNAVAILABLE and detail.code == common_pb2.BIZ_ERROR_CODE_QUEUE_UNAVAILABLE:
            return queue
        if (code == grpc.StatusCode.RESOURCE_EXHAUSTED
                and detail.code == common_pb2.BIZ_ERROR_CODE_QUEUE_OVERLOAD
                and (err.details() or "").lower() not in _LEGACY_SHUTDOWN):
            return queue
    elif isinstance(detail, error_details_pb2.ErrorInfo):
        if code == grpc.StatusCode.FAILED_PRECONDITION and detail.reason == "INSTANCE_RATE_LIMITED":
            return proxy
    elif detail is None:
        message = (err.details() or "").lower()
        if code == grpc.StatusCode.FAILED_PRECONDITION and message == "rate limit exceeded":
            return proxy
        if code == grpc.StatusCode.RESOURCE_EXHAUSTED and message in _LEGACY_OVERLOAD:
            return queue
    return None


# ---------- the shared gate ----------

# (signal name, table or RPC) -> the current pause ceiling in seconds. Absent means clear, which
# is the normal state: nothing is allocated and nothing is paid until something is rejected.
_gates = {}
_gates_lock = threading.Lock()

# How fast a gate forgets. Halving per success returns a table to full speed within a handful of
# accepted writes, while still holding the brakes long enough for a backlog to actually drain --
# the server accepts a trickle well before the queue is empty, so a gate that vanished on the
# first success would just re-collide.
_GATE_DECAY = 0.5


def _gate_key(signal: _Signal, what: str, table_id: Optional[str]) -> Tuple[str, str]:
    return (signal.name, table_id or what) if signal.per_table else (signal.name, what)


def _ceiling_for(what: str, table_id: Optional[str]) -> float:
    """The widest gate currently held against this call."""
    keys = [_gate_key(s, what, table_id) for s in _SIGNALS]
    with _gates_lock:
        return max([_gates.get(k, 0.0) for k in keys])


def _pause_for(what: str, table_id: Optional[str]) -> float:
    """How long this caller should wait before sending, given what is currently congested."""
    ceiling = _ceiling_for(what, table_id)
    # Full jitter: everyone waiting here is waiting on the same resource, and un-jittered waits
    # would send them all back at it in lockstep.
    return random.uniform(0, ceiling) if ceiling > 0 else 0.0


# A waiting thread decided how long to wait from the gate as it was when it went to sleep, and a
# wide gate means a wait of seconds. If the backlog clears in the meantime -- some other thread
# got a write through and decayed the gate to nothing -- that thread should not keep sleeping
# against congestion that is over. So the wait is taken in slices and abandoned as soon as the
# gate is clear, which is what keeps a short backlog from costing every thread a full pause.
_PAUSE_SLICE_S = 0.25


def _wait_out_gate(what: str, table_id: Optional[str]) -> None:
    remaining = _pause_for(what, table_id)
    while remaining > 0:
        nap = min(remaining, _PAUSE_SLICE_S)
        time.sleep(nap)
        remaining -= nap
        if remaining > 0 and _ceiling_for(what, table_id) <= 0:
            return


def _widen(signal: _Signal, what: str, table_id: Optional[str]) -> None:
    key = _gate_key(signal, what, table_id)
    with _gates_lock:
        _gates[key] = min(max(_gates.get(key, 0.0) * 2, signal.min_wait_s), signal.max_wait_s)


def _relax(what: str, table_id: Optional[str]) -> None:
    """Decay every gate this call could have been held by. A success is the only evidence the
    congestion is lifting, and it counts for the other threads too, not just this one."""
    with _gates_lock:
        for signal in _SIGNALS:
            key = _gate_key(signal, what, table_id)
            held = _gates.get(key)
            if held is None:
                continue
            decayed = held * _GATE_DECAY
            if decayed < signal.min_wait_s:
                del _gates[key]
            else:
                _gates[key] = decayed


def _reset_gates() -> None:
    """Test hook: forget all congestion state."""
    with _gates_lock:
        _gates.clear()


# ---------- budgets and notices ----------

def _wait_budget(signal: _Signal) -> float:
    """How long to keep retrying *signal*, in seconds; <= 0 means indefinitely."""
    raw = os.environ.get(signal.budget_env, "")
    if not raw:
        return signal.default_budget_s
    try:
        return float(raw)
    except ValueError:
        print(f"[blockdb] ignoring {signal.budget_env}={raw!r}: not a number, using "
              f"{signal.default_budget_s}s", file=sys.stderr, flush=True)
        return signal.default_budget_s


# Waiting is invisible from the outside (the call just takes longer), so say something once the
# wait stops being a blip -- then keep quiet, one notice per signal per interval, because every
# thread in a threaded writer is in here at the same time.
_NOTICE_AFTER_S = 5.0
_NOTICE_INTERVAL_S = 30.0
_notice_lock = threading.Lock()
_notice_due = {}


def _maybe_notice(signal: _Signal, what: str, waited_s: float) -> None:
    if waited_s < _NOTICE_AFTER_S:
        return
    now = time.monotonic()
    with _notice_lock:
        if now < _notice_due.get(signal.name, 0.0):
            return
        _notice_due[signal.name] = now + _NOTICE_INTERVAL_S
    print(f"[blockdb] {what} has been waiting {int(waited_s)}s on the {signal.name}. "
          f"{signal.advice}", file=sys.stderr, flush=True)


def call(what: str, fn, table_id: Optional[str] = None):
    """Run *fn*, waiting out any backpressure rejection; anything else propagates.

    what:     the RPC's name, for the waiting notice and for keying the non-table gates.
    table_id: the table being written, when there is one. The write queue congests per table, so
              passing it keeps one busy table from slowing writes to every other table.
    """
    started = time.monotonic()
    deadlines = {}
    while True:
        _wait_out_gate(what, table_id)
        try:
            result = fn()
        except grpc.RpcError as e:
            signal = classify(e)
            if signal is None:
                raise
            _widen(signal, what, table_id)
            budget = _wait_budget(signal)
            if budget > 0:
                deadline = deadlines.setdefault(signal.name, started + budget)
                if time.monotonic() >= deadline:
                    raise
            _maybe_notice(signal, what, time.monotonic() - started)
            continue
        _relax(what, table_id)
        return result
