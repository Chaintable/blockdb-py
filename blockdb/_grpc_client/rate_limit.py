"""Waiting out the proxy's per-instance rate limit on the batch-like RPCs.

Since emulator fb00476 the proxy caps a handful of RPCs at **100 requests per second per
instance**, each behind its own `rate.NewLimiter(100, 1)` -- rate 100/s with a burst of **1**, so
the bucket holds one token and refills every 10ms. Over that, the call comes back as
`FAILED_PRECONDITION: rate limit exceeded`.

The limited set (proxy/ingress/internal/blockdb/*.go):

    TableWriteService.UpsertRows        BlockWriteService.UpsertBlock
    TimeWriteService.UpsertTimeRows     BatchWriteService.InitWriteJob
    TableReadService.BatchGetRows

**Waiting is the whole answer, and it is safe.** The limiter runs in the proxy *before* the
request is forwarded upstream, so a rejected call never reached blockDB: nothing was written, no
job was created, and the retry is not a duplicate. That holds for the writes too, which is why
this module retries them at all -- the usual "never retry a write blindly" caution is about calls
that may have half-happened, and this one provably did not.

And there is nothing else to do with it. A burst of 1 means two calls 5ms apart already trip the
limit, which any threaded writer does by accident; it is a pacing signal, not a failure, and it
clears in milliseconds. Raising it at the caller would turn "the SDK is going a bit fast" into a
broken run, so instead every call backs off and retries, and a sustained overload simply settles
at the 100/s the proxy is willing to serve.

Backoff is **full jitter** (sleep uniformly from 0 to the current ceiling, doubling from 20ms to
1s) rather than a flat sleep: the callers that collide here are by definition all waiting on the
same bucket at the same moment, and un-jittered retries would just collide again in lockstep.

The wait is bounded by BLOCKDB_RATE_LIMIT_WAIT_S (default 300s, `0` = wait forever) so that a
genuinely stuck instance -- another process in the same instance eating the whole allowance, say
-- still ends in an error rather than a hang. On expiry the original `grpc.RpcError` is re-raised,
keeping the status code callers may already match on.
"""

import os
import random
import sys
import threading
import time

import grpc

# The proxy's wording (proxy/ingress/internal/authorizer.go: ErrRateLimitExceeded). Matching on
# the message and not on FAILED_PRECONDITION alone is deliberate: the same code carries unrelated
# and *permanent* failures from the backends (a slot that is no longer ALLOCATED, a table in the
# wrong state), and retrying those for minutes would be worse than reporting them.
_MARKER = "rate limit exceeded"

_WAIT_ENV = "BLOCKDB_RATE_LIMIT_WAIT_S"
DEFAULT_WAIT_S = 300.0

# One refill interval is 10ms, so that is the shortest wait worth taking; doubling from there
# approximates "wait your turn behind the N others colliding with you". The ceiling is the only
# real knob and it trades throughput against wasted calls -- a rejected call is not free, the
# proxy parses the whole request (rows included) before the limiter looks at it. Measured with 16
# threads x 20 single-row upserts through the proxy: cap 0.2s = 75 rows/s at 3.9 rejected per row,
# cap 0.5s = 65/s at 2.9, cap 1s = 60/s at 2.7. 0.5s sits at the knee.
_BACKOFF_MIN_S = 0.01
_BACKOFF_MAX_S = 0.5

# A rate-limited call is invisible from the outside (it just takes longer), so say something once
# the wait stops being a blip -- then keep quiet, one notice per process per interval, because
# every thread in a threaded writer is in here at the same time.
_NOTICE_AFTER_S = 5.0
_NOTICE_INTERVAL_S = 30.0
_notice_lock = threading.Lock()
_notice_due = 0.0


def is_rate_limited(err) -> bool:
    """Whether *err* is the proxy telling us to slow down (as opposed to any other
    FAILED_PRECONDITION, which is a real failure)."""
    return (isinstance(err, grpc.RpcError)
            and err.code() == grpc.StatusCode.FAILED_PRECONDITION
            and _MARKER in (err.details() or "").lower())


def _wait_budget() -> float:
    """How long to keep retrying, in seconds; <= 0 means indefinitely."""
    raw = os.environ.get(_WAIT_ENV, "")
    if not raw:
        return DEFAULT_WAIT_S
    try:
        return float(raw)
    except ValueError:
        print(f"[blockdb] ignoring {_WAIT_ENV}={raw!r}: not a number, using {DEFAULT_WAIT_S}s",
              file=sys.stderr, flush=True)
        return DEFAULT_WAIT_S


def _maybe_notice(what: str, waited_s: float) -> None:
    global _notice_due
    if waited_s < _NOTICE_AFTER_S:
        return
    now = time.monotonic()
    with _notice_lock:
        if now < _notice_due:
            return
        _notice_due = now + _NOTICE_INTERVAL_S
    print(f"[blockdb] {what} has been waiting {int(waited_s)}s on the proxy's rate limit "
          f"(100 requests/s per instance for batch-like RPCs). Nothing is broken and nothing was "
          f"lost -- the calls are being retried. To finish sooner, write in fewer, larger calls "
          f"or run fewer threads at once.", file=sys.stderr, flush=True)


def call(what: str, fn):
    """Run *fn*, waiting out `rate limit exceeded` rejections; anything else propagates.

    what: the RPC's name, for the waiting notice only.
    """
    started = time.monotonic()
    budget = _wait_budget()
    deadline = (started + budget) if budget > 0 else None
    ceiling = _BACKOFF_MIN_S
    while True:
        try:
            return fn()
        except grpc.RpcError as e:
            if not is_rate_limited(e):
                raise
            waited = time.monotonic() - started
            if deadline is not None and time.monotonic() >= deadline:
                raise
            _maybe_notice(what, waited)
        time.sleep(random.uniform(0, ceiling))
        ceiling = min(ceiling * 2, _BACKOFF_MAX_S)
