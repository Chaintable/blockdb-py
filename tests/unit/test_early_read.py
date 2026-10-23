"""Early read (READABLE events) on the **raw stream** -- `listen_events()` and the reconnect cursor.

The aligned `listen()` behaviour is tested elsewhere:

  - "each block once", "whichever comes first", "requires acts on COMMITTED only"
          -> test_early_read_aligned.py
  - two tables in `tables` are an AND (a height is released once both have it)
          -> test_phase3_subscribe.py (two_sources)
  - the bounded window of emitted heights
          -> test_phase3_subscribe.py (`_align._RecentHeights`)

What stays here is about the raw stream only: both kinds are yielded, `readiness=Committed`,
unknown kinds, and the cursor following COMMITTED alone.

"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blockdb._block_table.subscribe as subscribe_module  # noqa: E402
from blockdb import Committed, RowsReady
from blockdb import Subscribe  # noqa: E402
from blockdb._grpc_client.blockdb.events import (  # noqa: E402
    BlockData, L2Event, KIND_COMMITTED, KIND_READABLE,
)

TRACE = "chain.trace.eth"


def ev(table_id, height, kind, created_at):
    return L2Event(
        table_id=table_id,
        block=BlockData(id=f"0x{height:x}", height=height, timestamp="2026-09-16T00:00:00Z"),
        created_at=created_at,
        kind=kind,
    )


def fake_stream(monkeypatch, events, record_starts=None):
    """Replace subscribe_l2 with a stub that plays `events` once and ends; each connection's start
    is recorded in record_starts."""

    def _subscribe_l2(tables, start_at=None, on_call=None, lookback=None):
        if record_starts is not None:
            record_starts.append(start_at)
        if on_call is not None:
            on_call(_FakeCall())
        yield from events

    monkeypatch.setattr(subscribe_module._client, "subscribe_l2", _subscribe_l2)


class _FakeCall:
    def cancel(self):
        pass


def drain(sub, items):
    """Stop after `items` results, so the reconnect loop does not spin forever."""
    out = []
    gen = sub.listen_events()
    for item in gen:
        out.append(item)
        if len(out) >= items:
            break
    gen.close()
    return out


def test_both_kinds_by_default(monkeypatch):
    """Early read is on by default: both kinds are yielded, READABLE first."""
    fake_stream(monkeypatch, [
        ev(TRACE, 100, KIND_READABLE, 1000),
        ev(TRACE, 100, KIND_COMMITTED, 1001),
    ])
    got = drain(Subscribe(tables=[TRACE]), 2)
    assert [(b.block_height, k) for _t, b, k in got] == [
        (100, KIND_READABLE),
        (100, KIND_COMMITTED),
    ]


def test_early_read_off_yields_committed_only(monkeypatch):
    fake_stream(monkeypatch, [
        ev(TRACE, 100, KIND_READABLE, 1000),
        ev(TRACE, 100, KIND_COMMITTED, 1001),
        ev(TRACE, 101, KIND_READABLE, 1002),
        ev(TRACE, 101, KIND_COMMITTED, 1003),
    ])
    got = drain(Subscribe(tables=[TRACE], readiness=Committed), 2)
    assert [(t, b.block_height, k) for t, b, k in got] == [
        (TRACE, 100, KIND_COMMITTED),
        (TRACE, 101, KIND_COMMITTED),
    ]


def test_unknown_kind_is_dropped(monkeypatch):
    """A future kind means semantics not implemented here; guessing it is a block event would do the
    work twice."""
    fake_stream(monkeypatch, [
        ev(TRACE, 100, 7, 1000),       # a future kind
        ev(TRACE, 101, KIND_COMMITTED, 1001),
    ])
    got = drain(Subscribe(tables=[TRACE], readiness=RowsReady), 1)
    assert [b.block_height for _t, b, _k in got] == [101]


def test_cursor_only_follows_committed(monkeypatch):
    """READABLE does not move the cursor: a reconnect resumes after the last COMMITTED."""
    starts = []
    fake_stream(monkeypatch, [
        ev(TRACE, 100, KIND_COMMITTED, 1000),
        ev(TRACE, 101, KIND_READABLE, 1001),   # the stream breaks before 101's COMMITTED
    ], record_starts=starts)
    monkeypatch.setattr(subscribe_module, "RECONNECT_MIN_S", 0)
    monkeypatch.setattr(subscribe_module, "_fresh_enough", lambda s: s)
    drain(Subscribe(tables=[TRACE], readiness=RowsReady), 3)   # up to the second connection
    assert starts[0] is None
    assert starts[1] == 1000, "the cursor stays at 100's COMMITTED, not 101's READABLE"
