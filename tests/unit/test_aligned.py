"""The alignment state machine (`_align.Aligner`).

A small driver shim at the top keeps these cases in their original
`Aligned(sub, loose_align, strict_align)` shape -- loose = the sources (`tables`), strict = the
required tables (`requires`) -- and feeds them into `Aligner(tables, requires)`.

Alignment logic only, no network: the module-level `_query_consensus_height` is monkeypatched to a
controlled stub, and FakeSub feeds a fixed `(table_id, event)` sequence.

Covered (see the `_align` module docstring):
  - one source, no requires: every source block is yielded at once
  - the source first, requires behind: held until requires reaches that height
  - requires advancing with no source ready: nothing yielded (requires alone triggers nothing)
  - requires advancing judges only the ready heights in the diff range (old_con, new_con]
  - several sources: all must be ready
  - each height yielded once
  - requires going back (new_con < old_con): memory updated, nothing re-yielded or let out
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blockdb._block_table._align as aligned_module  # noqa: E402
from blockdb import WorldStateReadyEvent  # noqa: E402
from blockdb._block_table._align import Aligner  # noqa: E402


class Aligned:
    """Driver shim: the cases' original shape, with the real `Aligner` underneath."""

    def __init__(self, sub, loose_align=None, strict_align=None):
        self._sub = sub
        self._aligner = Aligner(loose_align or [], strict_align or [])

    def listen(self):
        for table_id, block in self._sub.listen():
            for aligned in self._aligner.feed(table_id, block):
                yield aligned


EVENT = "chaintable.event.eth"
LOG2 = "chaintable.log2.eth"
TOKEN = "token.token.eth"


class FakeSub:
    """A fake subscription yielding (table_id, event) in the given order."""

    def __init__(self, events):
        self._events = events

    def listen(self):
        for tid, blk in self._events:
            yield tid, blk


def blk(h):
    return WorldStateReadyEvent(block_id=f"b{h}", block_height=h, block_timestamp=str(h))


def patch_consensus(monkeypatch, values_by_table):
    """Replace _query_consensus_height: each call for a table returns the next value of its list.

    values_by_table: {table_id: [con1, con2, ...]}, consumed in call order.
    """
    iters = {k: iter(v) for k, v in values_by_table.items()}

    def _fake(table_id):
        try:
            return next(iters[table_id])
        except (KeyError, StopIteration):
            return 0

    monkeypatch.setattr(aligned_module, "_query_consensus_height", _fake)


# ---------------------------------------------------------------------------
# one source, no requires
# ---------------------------------------------------------------------------
def test_single_trigger_no_depends_yields_each_block(monkeypatch):
    patch_consensus(monkeypatch, {})
    sub = FakeSub([(EVENT, blk(100)), (EVENT, blk(101)), (EVENT, blk(102))])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100, 101, 102]


# ---------------------------------------------------------------------------
# the source first, requires not caught up -> not yielded
# ---------------------------------------------------------------------------
def test_trigger_before_depends_caught_up_holds(monkeypatch):
    # con_height starts at 0; one event block arrives and no requires event triggers a lookup
    patch_consensus(monkeypatch, {TOKEN: [0]})
    sub = FakeSub([(EVENT, blk(100))])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = list(aligned.listen())
    assert out == []  # 100 > con_height(0), held


# ---------------------------------------------------------------------------
# requires catching up releases the held source height
# ---------------------------------------------------------------------------
def test_depends_catch_up_releases_pending_trigger(monkeypatch):
    # event@100 arrives first and is held; a token event then moves con_height 0->100 -> 100 goes
    patch_consensus(monkeypatch, {TOKEN: [100]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (TOKEN, blk(100)),   # makes the requires branch re-read con_height
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


# ---------------------------------------------------------------------------
# requires advancing with no source ready -> nothing yielded
# ---------------------------------------------------------------------------
def test_depends_advance_without_trigger_yields_nothing(monkeypatch):
    patch_consensus(monkeypatch, {TOKEN: [100]})
    sub = FakeSub([(TOKEN, blk(100))])  # a requires event only, no source at all
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = list(aligned.listen())
    assert out == []


# ---------------------------------------------------------------------------
# the source arriving after requires is ready -> released at once
# ---------------------------------------------------------------------------
def test_trigger_after_depends_ready_yields_immediately(monkeypatch):
    # a token event first moves con_height to 200;
    # no source is ready for it, so nothing is yielded.
    # then event@150 arrives: con_height is already 200, 150 <= 200 -> released at once.
    # two values: the first for _con_of's lazy lookup, the second for that event's refresh
    patch_consensus(monkeypatch, {TOKEN: [200, 200]})
    sub = FakeSub([
        (TOKEN, blk(200)),
        (EVENT, blk(150)),
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [150]


# ---------------------------------------------------------------------------
# requires advancing judges only the ready heights in (old_con, new_con]
# ---------------------------------------------------------------------------
def test_depends_only_judges_diff_interval(monkeypatch):
    # event heights 100/150/250 all arrive first and are all held (con=0).
    # a token event moves con 0->200 in one go: only the ready {100,150} in (0,200] go,
    # 250 stays held.
    patch_consensus(monkeypatch, {TOKEN: [200]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (EVENT, blk(150)),
        (EVENT, blk(250)),
        (TOKEN, blk(200)),
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100, 150]  # 250 > 200, held


# ---------------------------------------------------------------------------
# requires advancing twice: the second releases the rest
# ---------------------------------------------------------------------------
def test_depends_second_advance_releases_remaining(monkeypatch):
    # the first token event (200) releases {100,150}; the second (300) releases 250.
    patch_consensus(monkeypatch, {TOKEN: [200, 300]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (EVENT, blk(150)),
        (EVENT, blk(250)),
        (TOKEN, blk(200)),   # con 0→200
        (TOKEN, blk(300)),   # con 200→300
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100, 150, 250]


# ---------------------------------------------------------------------------
# several sources: all must be ready
# ---------------------------------------------------------------------------
def test_multi_loose_requires_all_ready(monkeypatch):
    patch_consensus(monkeypatch, {})
    sub = FakeSub([
        (EVENT, blk(100)),   # only event is ready -> held
        (LOG2, blk(100)),    # log2 ready too -> 100 goes
    ])
    aligned = Aligned(sub, loose_align=[EVENT, LOG2], strict_align=[])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


def test_multi_loose_partial_then_other_height(monkeypatch):
    patch_consensus(monkeypatch, {})
    sub = FakeSub([
        (EVENT, blk(100)),
        (LOG2, blk(101)),    # different heights, neither is complete
        (EVENT, blk(101)),   # 101 now ready in both -> 101 goes
        (LOG2, blk(100)),    # 100 now ready in both -> 100 goes
    ])
    aligned = Aligned(sub, loose_align=[EVENT, LOG2], strict_align=[])
    out = [b.block_height for b in aligned.listen()]
    assert out == [101, 100]


# ---------------------------------------------------------------------------
# each height yielded once
# ---------------------------------------------------------------------------
def test_dedup_same_height_yields_once(monkeypatch):
    patch_consensus(monkeypatch, {})
    sub = FakeSub([
        (EVENT, blk(100)),
        (EVENT, blk(100)),   # the same height again
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


def test_dedup_with_depends_replay(monkeypatch):
    # event@100 goes at con=100; a later token advance must not release 100 again
    patch_consensus(monkeypatch, {TOKEN: [100, 150]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (TOKEN, blk(100)),   # releases 100
        (TOKEN, blk(150)),   # con 100->150, no ready source in (100,150] -> 100 not replayed
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


# ---------------------------------------------------------------------------
# requires going back: new_con < old_con -> memory updated, no judging, nothing let out
# ---------------------------------------------------------------------------
def test_depends_rollback_no_reyield_no_spurious(monkeypatch):
    # con first reaches 200 and releases {100,150}; then goes back to 120 (new_con < old_con) ->
    # no judging; event@130 then arrives with con at 120, 130 > 120 -> held.
    patch_consensus(monkeypatch, {TOKEN: [200, 120]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (EVENT, blk(150)),
        (TOKEN, blk(200)),   # con 0->200 releases 100,150
        (TOKEN, blk(120)),   # back 200->120: memory only
        (EVENT, blk(130)),   # 130 > con(120) → hold
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100, 150]


def test_depends_rollback_then_readvance_releases(monkeypatch):
    # advancing past 130 after going back -> 130 is released
    patch_consensus(monkeypatch, {TOKEN: [120, 130]})
    sub = FakeSub([
        (EVENT, blk(130)),
        (TOKEN, blk(120)),   # con 0->120: 130 > 120, held
        (TOKEN, blk(130)),   # con 120->130: (120,130] holds the ready 130 -> released
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [130]


# ---------------------------------------------------------------------------
# several required tables: every one must be >= h
# ---------------------------------------------------------------------------
def test_multi_depends_requires_all_caught_up(monkeypatch):
    TOKEN2 = "token.token2.eth"
    # event@100 held; token reaches 100 but token2 is still at 0 -> still held;
    # token2 reaches 100 too -> released.
    patch_consensus(monkeypatch, {TOKEN: [100], TOKEN2: [100]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (TOKEN, blk(100)),    # token con->100, token2 still 0 -> held
        (TOKEN2, blk(100)),   # token2 con->100 -> released
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN, TOKEN2])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


if __name__ == "__main__":
    import pytest
    sys.exit(pytest.main([__file__, "-v"]))


# ---------------------------------------------------------------- start_height / _con_of

def test_con_seeded_from_live_query_no_dead_window(monkeypatch):
    """A required table's watermark is looked up at once, without waiting for its own event --
    otherwise every source height before that lookup would be held."""
    calls = []

    def _q(name):
        calls.append(name)
        return 500

    monkeypatch.setattr(aligned_module, "_query_consensus_height", _q)
    sub = FakeSub([(EVENT, WorldStateReadyEvent(block_id="0x64", block_height=100, block_timestamp="t"))])
    got = [b.block_height for b in Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN]).listen()]
    assert got == [100], "requires is long past 500, so the first source height goes"
    assert calls == [TOKEN]


def test_con_of_queries_once_per_table(monkeypatch):
    """_con_of looks up once, then uses memory."""
    calls = []

    def _q(name):
        calls.append(name)
        return 500

    monkeypatch.setattr(aligned_module, "_query_consensus_height", _q)
    sub = FakeSub([
        (EVENT, WorldStateReadyEvent(block_id="0x64", block_height=100, block_timestamp="t")),
        (EVENT, WorldStateReadyEvent(block_id="0x65", block_height=101, block_timestamp="t")),
        (EVENT, WorldStateReadyEvent(block_id="0x66", block_height=102, block_timestamp="t")),
    ])
    got = [b.block_height for b in Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN]).listen()]
    assert got == [100, 101, 102]
    assert calls == [TOKEN], "three source events trigger a single lazy lookup"


def test_depends_start_height_lets_earlier_heights_through(monkeypatch):
    """An empty required table's watermark is start_height - 1: heights before its start are none of
    its business and go through."""
    monkeypatch.setattr(aligned_module, "_query_consensus_height", lambda name: 999)
    sub = FakeSub([(EVENT, WorldStateReadyEvent(block_id="0x3e7", block_height=999, block_timestamp="t"))])
    got = [b.block_height for b in Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN]).listen()]
    assert got == [999]


def test_depends_start_height_still_holds_from_start_on(monkeypatch):
    """Heights from the start on still wait for requires to really process them."""
    monkeypatch.setattr(aligned_module, "_query_consensus_height", lambda name: 999)
    sub = FakeSub([(EVENT, WorldStateReadyEvent(block_id="0x3e8", block_height=1000, block_timestamp="t"))])
    got = [b.block_height for b in Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN]).listen()]
    assert got == [], "requires is only at 999, so 1000 is held"


def test_query_consensus_height_zero_falls_back_to_start_height(monkeypatch):
    """The server answers "no consensus yet" as 0; for a table not starting at 0 that becomes
    start_height - 1."""
    monkeypatch.setattr(aligned_module, "get_consensus_height", lambda name: 0)
    monkeypatch.setattr(aligned_module, "_start_height", lambda name: 1000)
    assert aligned_module._query_consensus_height(TOKEN) == 999


def test_query_consensus_height_nonzero_ignores_start_height(monkeypatch):
    """Anything non-zero is the real watermark and is not translated."""
    monkeypatch.setattr(aligned_module, "get_consensus_height", lambda name: 1234)
    monkeypatch.setattr(aligned_module, "_start_height",
                        lambda name: (_ for _ in ()).throw(AssertionError("start_height must not be looked up")))
    assert aligned_module._query_consensus_height(TOKEN) == 1234
