"""Phase 3: Subscribe absorbs the alignment, takes `requires` and `lookback`.

The alignment rules themselves carried over from `Aligned` and are re-pinned here, plus the two
things the stream actually does in prod (out-of-order heights, the same block delivered more than
once) and the `get_block_rows` None-vs-[] distinction.

Run: `pytest test/test_phase3_subscribe.py`. test/ is gitignored and does not go into git.
"""

import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from blockdb import Committed, RowsReady
from blockdb import Subscribe, WorldStateReadyEvent
from blockdb._block_table import _align


# ---------------------------------------------------------------- argument normalisation

def test_a_single_table_does_not_need_a_list():
    s = Subscribe(tables="chain.event.op")
    assert s.tables == ["chain.event.op"] and s.requires == []


def test_tables_accept_objects_with_a_name():
    class T:
        name = "chain.event.op"

    assert Subscribe(tables=T()).tables == ["chain.event.op"]
    assert Subscribe(tables=[T(), "x.y.op"]).tables == ["chain.event.op", "x.y.op"]


def test_requires_defaults_to_none():
    assert Subscribe(tables="t").requires == []


def test_lookback_defaults_to_100():
    assert Subscribe(tables="t").lookback == 100


def test_negative_lookback_is_rejected():
    with pytest.raises(ValueError, match="lookback"):
        Subscribe(tables="t", lookback=-1)


def test_a_table_in_both_lists_is_subscribed_once():
    """Subscribing a dual-membership table twice would only deliver every event twice."""
    s = Subscribe(tables=["a.op", "b.op"], requires=["b.op", "c.op"])
    assert s._table_ids() == ["a.op", "b.op", "c.op"]


def test_a_non_table_is_reported_at_construction():
    with pytest.raises(TypeError, match="requires"):
        Subscribe(tables="t", requires=[123])


# ---------------------------------------------------------------- alignment rules

@pytest.fixture
def consensus(monkeypatch):
    """Replace the consensus-height lookup with a dict the test controls."""
    heights = {}
    monkeypatch.setattr(_align, "_query_consensus_height", lambda t: heights.get(t, 0))
    return heights


def blk(h):
    return WorldStateReadyEvent(block_id=f"0x{h:064x}", block_height=h, block_timestamp="2026-01-01T00:00:00Z")


def test_one_source_emits_every_height(consensus):
    a = _align.Aligner(["s"], [])
    assert [b.block_height for b in a.feed("s", blk(1))] == [1]
    assert [b.block_height for b in a.feed("s", blk(2))] == [2]


def test_two_sources_wait_for_both(consensus):
    a = _align.Aligner(["s1", "s2"], [])
    assert list(a.feed("s1", blk(7))) == []          # only one table is ready
    assert [b.block_height for b in a.feed("s2", blk(7))] == [7]


def test_requires_holds_a_height_back_until_consensus_reaches_it(consensus):
    consensus["dep"] = 5
    a = _align.Aligner(["s"], ["dep"])
    assert list(a.feed("s", blk(9))) == []            # 9 > consensus 5, held
    consensus["dep"] = 9
    assert [b.block_height for b in a.feed("dep", blk(9))] == [9]


def test_consensus_advancing_releases_every_ready_height_in_the_gap(consensus):
    consensus["dep"] = 0
    a = _align.Aligner(["s"], ["dep"])
    for h in (1, 2, 3):
        assert list(a.feed("s", blk(h))) == []
    consensus["dep"] = 3
    assert [b.block_height for b in a.feed("dep", blk(3))] == [1, 2, 3]


def test_a_dual_membership_table_takes_both_branches(consensus):
    """Both a source and required: taking only one branch leaves the watermark at 0 forever, or
    produces no candidate heights."""
    consensus["t"] = 4
    a = _align.Aligner(["t"], ["t"])
    assert [b.block_height for b in a.feed("t", blk(4))] == [4]


def test_no_source_table_is_rejected():
    with pytest.raises(ValueError, match="at least one table"):
        _align.Aligner([], ["dep"])


def test_undeclared_tables_are_ignored(consensus):
    a = _align.Aligner(["s"], [])
    assert list(a.feed("somewhere.else", blk(1))) == []


# ---------------------------------------------------------------- what the stream really does

def test_a_repeated_block_is_emitted_only_once(consensus):
    """The same block, same block_id, can arrive several times (created_at tens of seconds apart)."""
    a = _align.Aligner(["s"], [])
    assert [b.block_height for b in a.feed("s", blk(10))] == [10]
    assert list(a.feed("s", blk(10))) == []
    assert list(a.feed("s", blk(10))) == []


def test_out_of_order_heights_are_all_emitted(consensus):
    """A replay can arrive as 352, 354, 353, 355 -- out of order, and none may be lost."""
    a = _align.Aligner(["s"], [])
    got = []
    for h in (352, 354, 353, 355):
        got += [b.block_height for b in a.feed("s", blk(h))]
    assert sorted(got) == [352, 353, 354, 355]


def test_out_of_order_with_two_sources_still_joins(consensus):
    a = _align.Aligner(["s1", "s2"], [])
    got = []
    for t, h in (("s1", 2), ("s1", 1), ("s2", 1), ("s2", 2)):
        got += [b.block_height for b in a.feed(t, blk(h))]
    assert got == [1, 2]


# ---------------------------------------------------------------- start and cursor

class _Recorder:
    """Record the start_at / lookback each subscribe_l2 call receives."""

    def __init__(self, events=()):
        self.calls = []
        self.events = list(events)

    def subscribe_l2(self, tables, start_at=None, on_call=None, lookback=None):
        self.calls.append({"tables": list(tables), "start_at": start_at, "lookback": lookback})
        for ev in self.events:
            yield ev


class _WireBlock:
    """The wire BlockData shape is id / height / timestamp; the public event's fields are
    block_id / block_height / block_timestamp. The two must not be mixed up."""

    def __init__(self, height):
        self.id = f"0x{height:064x}"
        self.height = height
        self.timestamp = ""


class _Ev:
    def __init__(self, table_id, height, created_at, kind=0):
        self.table_id = table_id
        self.block = _WireBlock(height)
        self.created_at = created_at
        self.kind = kind


def _drain(sub, n):
    out = []
    for item in sub.listen_events():
        out.append(item)
        if len(out) >= n:
            sub.close()
            break
    return out


def test_the_first_connect_sends_lookback_and_no_cursor(monkeypatch):
    import blockdb._block_table.subscribe as m
    rec = _Recorder([_Ev("t", 5, 1000)])
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t", lookback=42)
    _drain(sub, 1)
    assert rec.calls[0]["lookback"] == 42 and rec.calls[0]["start_at"] is None


def test_after_an_event_the_reconnect_carries_the_cursor_not_lookback(monkeypatch):
    """lookback applies to the first connection only; a reconnect resumes from the cursor, or every
    reconnect would replay the whole window."""
    import time

    import blockdb._block_table.subscribe as m
    fresh = int(time.time()) - 60        # a fresh cursor, since CURSOR_MAX_AGE_S clamps old ones
    rec = _Recorder([_Ev("t", 5, fresh)])
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t", lookback=42)

    # not close(): that means "stop subscribing", after which listen returns at once. A reconnect
    # is the consumer leaving the loop (or the stream breaking) with Subscribe still usable.
    gen = sub.listen_events()
    next(gen)
    gen.close()
    assert sub._cursor == fresh

    rec.calls.clear()
    gen = sub.listen_events()
    next(gen)
    gen.close()
    assert rec.calls[0]["start_at"] == fresh
    assert rec.calls[0]["lookback"] is None


def test_close_stops_it_for_good(monkeypatch):
    import blockdb._block_table.subscribe as m
    rec = _Recorder([_Ev("t", 5, 1000)])
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t")
    _drain(sub, 1)                       # calls close() internally
    assert list(sub.listen_events()) == []


def test_lookback_zero_means_live_only(monkeypatch):
    import blockdb._block_table.subscribe as m
    rec = _Recorder([_Ev("t", 5, 1000)])
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t", lookback=0)
    _drain(sub, 1)
    assert rec.calls[0]["lookback"] == 0


def test_listen_aligns_while_listen_events_does_not(monkeypatch, consensus):
    """listen() yields aligned WorldStateReadyEvents; listen_events() the raw per-table events."""
    import blockdb._block_table.subscribe as m
    events = [_Ev("s1", 1, 10), _Ev("s2", 1, 11), _Ev("s1", 2, 12)]
    rec = _Recorder(events)
    monkeypatch.setattr(m, "_client", rec)

    sub = Subscribe(tables=["s1", "s2"])
    aligned = []
    for b in sub.listen():
        aligned.append(b.block_height)
        sub.close()
        break
    assert aligned == [1]                       # only s1 has height 2: held

    sub2 = Subscribe(tables=["s1", "s2"])
    raw = _drain(sub2, 3)
    assert [(t, b.block_height) for t, b, _k in raw] == [("s1", 1), ("s2", 1), ("s1", 2)]


def test_a_source_block_announced_twice_is_emitted_once(monkeypatch, consensus):
    """A source releases on whichever announcement comes first (READABLE included), and each
    height is emitted once.
    The requires side acts on COMMITTED only -- that rule is pinned in test_early_read_aligned.py."""
    import blockdb._block_table.subscribe as m
    rec = _Recorder([_Ev("s", 1, 10, kind=1), _Ev("s", 1, 11, kind=0)])
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="s", readiness=RowsReady)
    got = []
    for b in sub.listen():
        got.append(b.block_height)
        sub.close()
        break
    assert got == [1]


# ---------------------------------------------------------------- public surface

def test_aligned_is_gone():
    import blockdb
    assert not hasattr(blockdb, "Aligned")
    assert "Aligned" not in blockdb.__all__


# ------------------------------------------------- refused: raise vs quietly degrade

class _Rejecting:
    """The very first connection is refused by the server with INVALID_ARGUMENT."""

    def __init__(self):
        self.calls = []

    def subscribe_l2(self, tables, start_at=None, on_call=None, lookback=None):
        self.calls.append({"start_at": start_at, "lookback": lookback})
        raise _fake_invalid_argument()
        yield  # pragma: no cover - makes it a generator


_REJECTION = "lookback 5000 ... beyond the 1h0m0s subscribe.max_lookback"


def _fake_invalid_argument(message=_REJECTION):
    """A real grpc error's str() carries the details; so does this one, or the test could not tell
    whether the message gets through."""
    import grpc

    class _E(grpc.RpcError):
        def code(self):
            return grpc.StatusCode.INVALID_ARGUMENT

        def details(self):
            return message

        def __str__(self):
            return f"status = INVALID_ARGUMENT\n\tdetails = {message!r}"

    return _E()


def test_a_rejected_lookback_raises_instead_of_silently_going_live_only(monkeypatch):
    """The caller asked for the last N blocks and the server cannot serve them: say so, instead of
    quietly handing back a different subscription."""
    import blockdb._block_table.subscribe as m
    rec = _Rejecting()
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t", lookback=5000)
    with pytest.raises(Exception) as excinfo:
        next(sub.listen_events())
    assert "max_lookback" in str(excinfo.value)
    assert len(rec.calls) == 1               # no silent retry


class _Window:
    """Refuses any lookback above `limit`, the way the server refuses one older than an hour."""

    def __init__(self, limit, message=_REJECTION):
        self.limit, self.message, self.calls = limit, message, []

    def subscribe_l2(self, tables, start_at=None, on_call=None, lookback=None):
        self.calls.append({"start_at": start_at, "lookback": lookback})
        if lookback is not None and lookback > self.limit:
            raise _fake_invalid_argument(self.message)
        yield _Ev("t", 5, int(time.time()))


@pytest.mark.parametrize("limit, accepted", [(100, 100), (70, 56), (1, 1), (0, 0)])
def test_the_default_lookback_is_shortened_until_the_server_takes_it(monkeypatch, capsys, limit,
                                                                     accepted):
    """lens, 2026-12-21: about 70 blocks an hour, so the default 100 was refused and every restart
    crashed on it again."""
    import blockdb._block_table.subscribe as m
    server = _Window(limit)
    monkeypatch.setattr(m, "_client", server)
    began = time.monotonic()
    assert len(_drain(Subscribe(tables="t"), 1)) == 1
    assert time.monotonic() - began < 1            # a refusal is not a fault: no backoff
    assert server.calls[0]["lookback"] == 100      # the full default is always asked for first
    assert server.calls[-1] == {"start_at": None, "lookback": accepted}
    lines = [x for x in capsys.readouterr().out.splitlines() if "default lookback" in x]
    assert len(lines) == (0 if accepted == 100 else 1)
    if lines:
        assert (f"last {accepted} blocks" if accepted else "new blocks only") in lines[0]


def test_passing_100_explicitly_is_not_the_default(monkeypatch):
    import blockdb._block_table.subscribe as m
    server = _Window(70)
    monkeypatch.setattr(m, "_client", server)
    with pytest.raises(Exception, match="max_lookback"):
        next(Subscribe(tables="t", lookback=100).listen_events())
    assert len(server.calls) == 1


def test_another_invalid_argument_still_raises_with_the_default_lookback(monkeypatch):
    """A bad table id fails at any lookback, so shortening it would hide the error."""
    import blockdb._block_table.subscribe as m
    server = _Window(-1, message="invalid table id")
    monkeypatch.setattr(m, "_client", server)
    with pytest.raises(Exception, match="invalid table id"):
        next(Subscribe(tables="t").listen_events())
    assert len(server.calls) == 1


def test_a_rejected_cursor_does_drop_to_live_only(monkeypatch):
    """The cursor is internal: after an outage longer than an hour it is refused, and falling back
    to new blocks only is right; the gap is the hole repair's to fill."""
    import blockdb._block_table.subscribe as m
    rec = _Rejecting()
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t", lookback=0)
    sub._cursor = 1_000_000_000              # as if events had already arrived
    gen = sub.listen_events()
    t = threading.Thread(target=lambda: [x for x in gen], daemon=True)
    t.start()
    time.sleep(0.3)
    sub.close()
    t.join(timeout=3)
    assert rec.calls[0]["start_at"] is not None   # the first attempt carries the cursor
    assert sub._cursor is None                    # dropped once refused


# ---------------------------------------------------- no growth on a long run (bounded window)

def test_the_emitted_height_window_is_bounded(consensus):
    """A subscription lives as long as the process, so an unbounded "already emitted" set is a
    slow leak -- and alignment has two per-table structures to keep bounded as well."""
    from blockdb._block_table._align import _RecentHeights

    seen = _RecentHeights(keep=3)
    for h in (1, 2, 3):
        seen.add(h)
    assert 1 in seen
    seen.add(4)
    assert 1 not in seen and 4 in seen      # the oldest is evicted
    assert len(seen._seen) == 3


def test_a_yielded_height_stops_being_held_per_table(consensus):
    """Once a height is emitted, the per-table ready set and block dict must let it go -- they are
    where the real leak would be."""
    a = _align.Aligner(["s1", "s2"], [])
    list(a.feed("s1", blk(5)))
    assert 5 in a._ready["s1"] and 5 in a._blocks["s1"]    # not aligned yet, kept
    out = [b.block_height for b in a.feed("s2", blk(5))]
    assert out == [5]
    for t in ("s1", "s2"):
        assert 5 not in a._ready[t] and 5 not in a._blocks[t]


def test_a_repeat_after_pruning_is_still_not_re_emitted(consensus):
    """The same height arriving again after pruning must not be emitted a second time."""
    a = _align.Aligner(["s"], [])
    assert [b.block_height for b in a.feed("s", blk(9))] == [9]
    assert list(a.feed("s", blk(9))) == []
