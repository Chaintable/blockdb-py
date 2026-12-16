"""A reconnect's replay: listen() does not feed again what the replay sends again.

The cursor is a COMMITTED's created_at in whole seconds and the server replays from the start of
that second, so every event of the second already delivered comes again. Fed again, a block's
COMMITTED that arrived after the next block's READABLE reads as a switch back. Pins:
  - a replay of the cursor's second emits nothing again (one source, and with a required table)
  - an event identical to one delivered before the break, but not delivered itself, still counts
  - an event lost before the break is fed in its place: the rest of that table's replay is fed
  - listen_events() still yields the replay, as delivered
  - a new listen() starts a new alignment, so it is fed the replay
  - the bookkeeping never drops an event that was not delivered: each event is expected once,
    and only what the replay surely sends (delivered at or after its second)
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import blockdb._block_table._align as align_module  # noqa: E402
import blockdb._block_table.subscribe as subscribe_module  # noqa: E402
from blockdb import Subscribe  # noqa: E402
from blockdb._block_table.subscribe import _Redelivery  # noqa: E402
from blockdb._grpc_client.blockdb.events import (  # noqa: E402
    BlockData, L2Event, KIND_COMMITTED, KIND_READABLE,
)

TRACE = "chain.trace.eth"
REG = "price.liquidity_pool.eth"
H = 26302532
ORPHAN = "0xc2c6"
CANON = "0x25b7"
NEXT = "0x77d1"
S = 1_765_000_000


def ev(block_id, kind, created_at=S, h=H, table=TRACE):
    return L2Event(table_id=table,
                   block=BlockData(id=block_id, height=h, timestamp="2026-12-15T00:00:00Z"),
                   created_at=created_at, kind=kind)


# One reorg at H within one second: ORPHAN, then CANON, the READABLEs ahead of the COMMITTEDs.
REORG = [ev(ORPHAN, KIND_READABLE), ev(CANON, KIND_READABLE),
         ev(ORPHAN, KIND_COMMITTED), ev(CANON, KIND_COMMITTED)]


def connections(monkeypatch, sub, plays, starts=None):
    """Each connection plays the next list of events and ends; once they run out, close()."""
    plays = iter(plays)

    def _subscribe_l2(tables, start_at=None, on_call=None, lookback=None):
        if starts is not None:
            starts.append(start_at)
        events = next(plays, None)
        if events is None:
            sub.close()
            return
        yield from events

    monkeypatch.setattr(subscribe_module._client, "subscribe_l2", _subscribe_l2)
    monkeypatch.setattr(subscribe_module, "RECONNECT_MIN_S", 0)
    monkeypatch.setattr(subscribe_module, "_fresh_enough", lambda s: s)


def emitted(events):
    return [(e.block_height, e.block_id) for e in events]


def test_a_replay_of_the_cursors_second_emits_nothing_again(monkeypatch, capsys):
    sub = Subscribe(tables=[TRACE], lookback=0)
    starts = []
    connections(monkeypatch, sub, [REORG, REORG], starts)
    assert emitted(sub.listen()) == [(H, ORPHAN), (H, CANON)], \
        "the replayed ORPHAN COMMITTED must not switch the height back"
    assert starts[:2] == [None, S]


def test_a_committed_lost_before_the_break_is_fed_in_its_place(monkeypatch, capsys):
    # ORPHAN's COMMITTED was lost on the live path. The replay sends it between repeats; left
    # out, CANON's repeated COMMITTED would make ORPHAN's look newer, and the height would end on
    # the orphan. So from the lost event on, the table's replay is fed as delivered.
    sub = Subscribe(tables=[TRACE], lookback=0)
    live = [e for e in REORG if not (e.block.id == ORPHAN and e.kind == KIND_COMMITTED)]
    connections(monkeypatch, sub, [live, REORG])
    out = emitted(sub.listen())
    assert out[-1] == (H, CANON), out


def test_an_identical_event_not_delivered_before_the_break_still_counts(monkeypatch, capsys):
    # The chain switches back to ORPHAN within the same second, after the break: its COMMITTED
    # is identical to the one delivered before, but this one was not.
    sub = Subscribe(tables=[TRACE], lookback=0)
    connections(monkeypatch, sub, [REORG, REORG + [ev(ORPHAN, KIND_COMMITTED)]])
    assert emitted(sub.listen()) == [(H, ORPHAN), (H, CANON), (H, ORPHAN)]


def test_a_replayed_required_committed_does_not_hold_anything_back(monkeypatch, capsys):
    con = {REG: H - 1}
    monkeypatch.setattr(align_module, "_query_consensus_height", lambda name: con[name])
    sub = Subscribe(tables=[TRACE], requires=[REG], lookback=0)
    first = [ev(CANON, KIND_COMMITTED), ev("0xreg", KIND_COMMITTED, table=REG)]
    later = [ev(NEXT, KIND_COMMITTED, S + 1, H + 1),
             ev("0xreg2", KIND_COMMITTED, S + 1, H + 1, table=REG)]

    def advance(events, height):
        for e in events:
            if e.table_id == REG:
                con[REG] = height
            yield e

    connections(monkeypatch, sub, [advance(first, H), advance(first + later, H + 1)])
    assert emitted(sub.listen()) == [(H, CANON), (H + 1, NEXT)]


def test_listen_events_still_yields_the_replay(monkeypatch):
    sub = Subscribe(tables=[TRACE], lookback=0)
    connections(monkeypatch, sub, [REORG, REORG])
    assert len(list(sub.listen_events())) == 8


def test_a_new_listen_is_fed_the_replay(monkeypatch, capsys):
    # A new listen() aligns from scratch; what the old one was holding is only in the replay.
    sub = Subscribe(tables=[TRACE], lookback=0)
    tail = [ev(NEXT, KIND_COMMITTED, S + 1, H + 1)]
    connections(monkeypatch, sub, [REORG + tail, REORG + tail])
    gen = sub.listen()
    first = [next(gen) for _ in range(3)]
    gen.close()
    assert emitted(first) == [(H, ORPHAN), (H, CANON), (H + 1, NEXT)]
    assert emitted(sub.listen()) == [(H, ORPHAN), (H, CANON), (H + 1, NEXT)]


def test_redelivery_expects_each_event_once():
    # Dropping an event that was not delivered can leave a height on an orphan for good; feeding
    # one twice cannot. So an identical event beyond the first is let through.
    r = _Redelivery()
    r.reconnect(None)
    e = (TRACE, ORPHAN, H, KIND_COMMITTED, S)
    assert not r.again(e) and not r.again(e), "delivered twice"
    r.reconnect(S)
    assert r.again(e), "the replay sends it again"
    assert not r.again(e), "an identical one beyond the first gets through"


def test_redelivery_expects_only_what_the_replay_surely_sends():
    r = _Redelivery()
    at_cursor = (TRACE, CANON, H, KIND_READABLE, S)
    later = (TRACE, CANON, H, KIND_COMMITTED, S + 1)
    early = (TRACE, ORPHAN, H, KIND_READABLE, S - 5)       # the replay may or may not send it
    unstamped = (TRACE, CANON, H, KIND_COMMITTED, 0)
    for e in (early, at_cursor, later, unstamped):
        assert not r.again(e)
    r.cursor_moved(S)
    r.reconnect(S)
    assert r.again(at_cursor) and r.again(later), "at or after the replay's second: sent again"
    assert not r.again(early), "older than the replay's second: fed again rather than risk a drop"
    assert not r.again(unstamped), "without a created_at it is never expected"
    r.reconnect(None)
    assert not r.again(at_cursor), "no cursor: nothing is replayed"


def test_redelivery_stops_dropping_a_table_at_its_first_undelivered_event():
    r = _Redelivery()
    first, second = (TRACE, ORPHAN, H, KIND_READABLE, S), (TRACE, CANON, H, KIND_READABLE, S)
    lost = (TRACE, ORPHAN, H, KIND_COMMITTED, S)
    other = ("chain.event.eth", CANON, H, KIND_COMMITTED, S)
    for e in (first, second, other):
        assert not r.again(e)
    r.reconnect(S)
    assert r.again(first)
    assert not r.again(lost), "not delivered before the break"
    assert not r.again(second), "the rest of this table's replay is fed as delivered"
    assert r.again(other), "another table's replay is still left out"
