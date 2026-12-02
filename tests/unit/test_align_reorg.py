"""A reorg: the same height announced again with a different block.

A repeat is only the block yielded last at a height; any other block is a reorg and is emitted
again, so the consumer overwrites what it wrote for the orphan. Pins:
  - a block new to an already-emitted height is emitted again (one source, and several)
  - only the block yielded last is a repeat (the COMMITTED after a READABLE, a re-publish)
  - a switch back to a block seen there earlier (C -> X -> C) is emitted again, one source and several
  - before emitting, a new block replaces the held one, and every source must announce the new block;
    a source repeating what it announced before the switch does not switch the height back
  - requires still hold back a re-emitted height
  - a replaced height nothing will complete is still released by the sweep (no leak)
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import blockdb._block_table._align as align_module  # noqa: E402
from blockdb import WorldStateReadyEvent  # noqa: E402
from blockdb._block_table._align import Aligner, _RecentHeights  # noqa: E402
from blockdb._grpc_client.blockdb.events import KIND_COMMITTED, KIND_READABLE  # noqa: E402

EVENT = "chain.event.eth"
TRACE = "chain.trace.eth"
REG = "price.liquidity_pool.eth"

H = 26302532
ORPHAN = "0xc2c6"
CANON = "0x25b7"


def ev(block_id, h=H):
    return WorldStateReadyEvent(block_id=block_id, block_height=h, block_timestamp="2026-10-30T02:18:35Z")


def feed(a, table, block_id, h=H, kind=KIND_COMMITTED):
    return [(b.block_height, b.block_id) for b in a.feed(table, ev(block_id, h), kind)]


def consensus(monkeypatch, values=None):
    """Fixed consensus heights per table (0 for any other)."""
    values = values or {}
    monkeypatch.setattr(align_module, "_query_consensus_height", lambda name: values.get(name, 0))
    return values


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def test_one_source_re_emits_the_replacement_block(monkeypatch):
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON) == [(H, CANON)], "the replacement block must not be taken for a repeat"


def test_only_the_block_yielded_last_is_a_repeat(monkeypatch):
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, ORPHAN, kind=KIND_READABLE) == [(H, ORPHAN)]
    assert feed(a, EVENT, ORPHAN) == [], "the COMMITTED after a READABLE is the same block"
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == [(H, CANON)]
    assert feed(a, EVENT, CANON) == []
    assert feed(a, EVENT, CANON) == [], "a re-publish of the block yielded last is a repeat"
    assert a._ready[EVENT] == set() and a._blocks[EVENT] == {}, "repeats leave nothing held"


def test_a_switch_back_to_an_earlier_block_is_emitted_again(monkeypatch):
    # The chain goes C -> X -> C at one height. The third announcement is the canonical block
    # again and must reach the consumer, or its rows stay on X.
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == [(H, CANON)]
    assert feed(a, EVENT, CANON) == []
    assert feed(a, EVENT, ORPHAN, kind=KIND_READABLE) == [(H, ORPHAN)]
    assert feed(a, EVENT, ORPHAN) == []
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == [(H, CANON)], "the switch back is a reorg"
    assert feed(a, EVENT, CANON) == []
    assert a._ready[EVENT] == set() and a._blocks[EVENT] == {} and H not in a._current


def test_several_sources_follow_a_switch_back(monkeypatch):
    consensus(monkeypatch)
    a = Aligner([EVENT, TRACE], [])
    feed(a, EVENT, CANON)
    assert feed(a, TRACE, CANON) == [(H, CANON)]
    assert feed(a, EVENT, ORPHAN) == []
    assert feed(a, TRACE, ORPHAN) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON) == [], "the other source has not switched back yet"
    assert feed(a, TRACE, CANON) == [(H, CANON)]


def test_several_sources_re_emit_once_all_announce_the_new_block(monkeypatch):
    consensus(monkeypatch)
    a = Aligner([EVENT, TRACE], [])
    feed(a, EVENT, ORPHAN)
    assert feed(a, TRACE, ORPHAN) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON) == [], "the other source has not announced the new block yet"
    assert feed(a, TRACE, CANON) == [(H, CANON)]


def test_held_height_switches_to_the_new_block_before_emitting(monkeypatch):
    consensus(monkeypatch)
    a = Aligner([EVENT, TRACE], [])
    feed(a, EVENT, ORPHAN)
    assert feed(a, TRACE, CANON) == [], "the sources disagree on the block: not aligned"
    assert H not in a._ready[EVENT], "the mark left for the replaced block no longer counts"
    assert feed(a, EVENT, ORPHAN) == [], "the source repeating what it announced before the switch"
    assert feed(a, EVENT, CANON) == [(H, CANON)]
    assert feed(a, TRACE, ORPHAN) == [] and feed(a, EVENT, CANON) == []


def test_requires_still_hold_back_a_re_emitted_height(monkeypatch):
    con = consensus(monkeypatch, {REG: H})
    a = Aligner([EVENT], [REG])
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    con[REG] = H - 1                         # the required table was rolled back with the reorg
    feed(a, REG, "0xreg", h=H - 1)
    assert feed(a, EVENT, CANON) == []
    con[REG] = H
    assert feed(a, REG, "0xreg2") == [(H, CANON)]


def test_a_replaced_height_nothing_completes_is_still_released(monkeypatch):
    consensus(monkeypatch)
    clock = Clock()
    a = Aligner([EVENT, TRACE], [], clock=clock)
    feed(a, EVENT, ORPHAN)
    feed(a, TRACE, ORPHAN)
    feed(a, EVENT, CANON)                    # TRACE never announces the replacement
    feed(a, TRACE, "0xnext", h=H + 1)
    clock.t += align_module.HOPELESS_GRACE_S + align_module.SWEEP_S
    feed(a, EVENT, "0xnext", h=H + 1)        # triggers the sweep
    assert H not in a._held_since and H not in a._current and H not in a._latest
    assert a.backlog()["held"] == 0


def test_the_window_remembers_the_block_yielded_last_and_stays_bounded():
    seen = _RecentHeights(keep=2)
    seen.add(1, "a")
    seen.add(1, "b")
    assert seen.block_at(1) == "b"
    seen.add(2, "c")
    seen.add(3, "d")
    assert 1 not in seen and seen.block_at(1) is None
    assert len(seen._seen) == 2
