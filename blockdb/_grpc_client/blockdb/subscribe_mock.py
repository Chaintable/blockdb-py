"""Mock implementation: a queue-driven fake stream (L2 block events).

Test code feeds events through push_l2, and subscribe_l2 yields the queued events matching a
table_id in order. It stops when the queue is empty and _closed=True; otherwise it sleeps briefly
each round to avoid a busy loop.
"""

import time
from collections import deque

from blockdb._grpc_client.blockdb.events import (
    L2Event, BlockData, KIND_COMMITTED, KIND_READABLE,
)

_l2_queue = deque()
_closed = False
_poll_interval = 0.01


def reset():
    global _closed
    _l2_queue.clear()
    _closed = False


def close():
    """For tests: mark it closed so the generator exits once the queue is empty."""
    global _closed
    _closed = True


def push_l2(event: L2Event):
    _l2_queue.append(event)


class _MockCall:
    """A fake call object implementing only cancel() -- like a real stream, it supports being
    stopped from another thread."""

    def __init__(self):
        self.cancelled = False

    def cancel(self):
        self.cancelled = True


def _filter_and_yield(queue, tables, call):
    want = set(tables) if tables else None
    while not call.cancelled:
        if queue:
            ev = queue.popleft()
            if want is None or ev.table_id in want:
                yield ev
            continue
        if _closed:
            return
        time.sleep(_poll_interval)


def subscribe_l2(tables, start_at=None, on_call=None, lookback=None):
    call = _MockCall()
    if on_call is not None:
        on_call(call)
    yield from _filter_and_yield(_l2_queue, tables, call)


__all__ = [
    "subscribe_l2",
    "push_l2", "reset", "close",
    "L2Event", "BlockData",
    # So a test can feed an early-read event: push_l2(L2Event(..., kind=KIND_READABLE))
    "KIND_COMMITTED", "KIND_READABLE",
]
