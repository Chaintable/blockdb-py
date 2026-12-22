"""A reorg: the same height announced again with a different block.

A repeat is only the block yielded last at a height; any other block is a reorg and is emitted
again, so the consumer overwrites what it wrote for the orphan. Pins:
  - a block new to an already-emitted height is emitted again (one source, and several)
  - only the block yielded last is a repeat (the COMMITTED after a READABLE, a re-publish)
  - a switch back to a block seen there earlier (C -> X -> C) is emitted again, one source and several;
    when that block was committed there before, on its COMMITTED rather than its READABLE
  - COMMITTED decides and a READABLE only announces a block new to the height: a late COMMITTED
    after the next block's READABLE, a late or re-published READABLE do not switch the height back
  - over every order of one source's two kinds (each kind in write order), with a replay from an
    earlier event or a re-published READABLE, the last block emitted is the one whose COMMITTED
    came last
  - before emitting, a new block replaces the held one, and every source must announce the new block;
    a source repeating what it announced before the switch does not switch the height back
  - a source's mark counts while its last announcement is the height's block: a slower source's
    stale announcement (a late COMMITTED, a restart's replay running behind) only delays the new
    block, it does not lose it; a source that announced the new block can still switch back
  - over every interleaving of two sources' announcements, the last block emitted is the height's
    final block, and no replaced block is emitted after its replacement
  - requires still hold back a re-emitted height
  - a replaced height nothing will complete is still released by the sweep (no leak)
"""

import itertools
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
OTHER = "0x9a1f"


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
    # again and must reach the consumer, or its rows stay on X. C was committed there before, so
    # its READABLE cannot be told from a late or re-published one: its COMMITTED announces it.
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == [(H, CANON)]
    assert feed(a, EVENT, CANON) == []
    assert feed(a, EVENT, ORPHAN, kind=KIND_READABLE) == [(H, ORPHAN)]
    assert feed(a, EVENT, ORPHAN) == []
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == [], "C was committed here before"
    assert feed(a, EVENT, CANON) == [(H, CANON)], "the switch back is a reorg"
    assert a._ready[EVENT] == set() and a._blocks[EVENT] == {} and H not in a._current


def test_a_late_committed_after_the_next_readable_is_not_a_switch_back(monkeypatch):
    # The two kinds are not ordered against each other: the next block's READABLE can come before
    # the previous block's COMMITTED. That COMMITTED only confirms the orphan's READABLE; read as
    # an announcement it emits the orphan again, after the canonical block.
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, ORPHAN, kind=KIND_READABLE) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == [(H, CANON)]
    assert feed(a, EVENT, ORPHAN) == [], "the orphan's late COMMITTED is not a switch back"
    assert feed(a, EVENT, CANON) == []


def test_a_late_readable_of_a_replaced_block_is_not_a_switch_back(monkeypatch):
    # A block's READABLE can come after its own COMMITTED, and after the next block's.
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON) == [(H, CANON)]
    assert feed(a, EVENT, ORPHAN, kind=KIND_READABLE) == [], "the orphan's late READABLE"
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == []


def test_a_re_published_readable_is_not_a_switch_back(monkeypatch):
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, ORPHAN, kind=KIND_READABLE) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == [(H, CANON)]
    assert feed(a, EVENT, ORPHAN, kind=KIND_READABLE) == [], "the orphan's READABLE again"
    assert feed(a, EVENT, ORPHAN) == [] and feed(a, EVENT, CANON) == []


def test_a_committed_overtaken_by_a_newer_readable_still_ends_on_the_newest(monkeypatch):
    # ORPHAN is written first with no READABLE (an oversized trace block), CANON second, and
    # CANON's READABLE comes before ORPHAN's COMMITTED. Nothing tells that COMMITTED from a newer
    # write, so it is announced; CANON's COMMITTED then announces CANON again.
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == [(H, CANON)]
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON) == [(H, CANON)]


def test_the_last_committed_wins_over_a_later_readable(monkeypatch):
    # Both READABLEs come first, then ORPHAN's COMMITTED, then CANON's: CANON's COMMITTED came
    # last, so it announces CANON although ORPHAN's READABLE came later. Had BlockDB committed
    # CANON first and two replicas published out of order, the stream would be the same: the SDK
    # cannot tell, and ends on the last COMMITTED received.
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == [(H, CANON)]
    assert feed(a, EVENT, ORPHAN, kind=KIND_READABLE) == [(H, ORPHAN)]
    assert feed(a, EVENT, ORPHAN) == []
    assert feed(a, EVENT, CANON) == [(H, CANON)]


def test_what_decides_an_announcement_stays_bounded(monkeypatch):
    consensus(monkeypatch)
    monkeypatch.setattr(align_module, "RECENT_HEIGHTS", 2)
    a = Aligner([EVENT], [])
    for h in (H, H + 1, H + 2):
        feed(a, EVENT, CANON, h=h, kind=KIND_READABLE)
        feed(a, EVENT, CANON, h=h)
    assert list(a._kinds) == [(EVENT, H + 1), (EVENT, H + 2)]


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


def test_a_late_committed_of_the_yielded_block_does_not_lose_the_new_block(monkeypatch):
    # EVENT has announced both kinds of the new block when TRACE's COMMITTED for the orphan
    # arrives. EVENT has nothing more to announce, so its mark for CANON must count again once
    # TRACE announces CANON.
    consensus(monkeypatch)
    a = Aligner([EVENT, TRACE], [])
    feed(a, EVENT, ORPHAN, kind=KIND_READABLE)
    assert feed(a, TRACE, ORPHAN, kind=KIND_READABLE) == [(H, ORPHAN)]
    assert feed(a, EVENT, ORPHAN) == []
    assert feed(a, EVENT, CANON, kind=KIND_READABLE) == []
    assert feed(a, EVENT, CANON) == []
    assert feed(a, TRACE, ORPHAN) == [], "TRACE's late COMMITTED for the block yielded last"
    assert feed(a, TRACE, CANON, kind=KIND_READABLE) == [(H, CANON)]
    assert feed(a, TRACE, CANON) == []


def test_a_late_committed_between_the_new_blocks_kinds_does_not_lose_the_new_block(monkeypatch):
    # Same, but EVENT's COMMITTED for CANON comes after TRACE's late one, and is EVENT repeating
    # what it announced before the switch.
    consensus(monkeypatch)
    a = Aligner([EVENT, TRACE], [])
    feed(a, EVENT, ORPHAN, kind=KIND_READABLE)
    assert feed(a, TRACE, ORPHAN, kind=KIND_READABLE) == [(H, ORPHAN)]
    feed(a, EVENT, ORPHAN)
    feed(a, EVENT, CANON, kind=KIND_READABLE)
    assert feed(a, TRACE, ORPHAN) == []
    assert feed(a, EVENT, CANON) == []
    assert feed(a, TRACE, CANON, kind=KIND_READABLE) == [(H, CANON)]


def test_a_source_that_announced_the_new_block_can_still_switch_back(monkeypatch):
    # EVENT announced CANON and then ORPHAN again: by EVENT's write order the chain went back to
    # ORPHAN, so this is a reorg and the height waits for ORPHAN.
    consensus(monkeypatch)
    a = Aligner([EVENT, TRACE], [])
    feed(a, EVENT, ORPHAN)
    assert feed(a, TRACE, ORPHAN) == [(H, ORPHAN)]
    feed(a, EVENT, CANON)
    assert feed(a, EVENT, ORPHAN) == []
    assert a._current[H] == ORPHAN, "EVENT's switch back is taken"
    assert feed(a, TRACE, ORPHAN) == [(H, ORPHAN)]


def test_a_replay_running_ahead_on_one_source_still_emits_the_new_block(monkeypatch):
    # A restarted process replays the recent blocks with nothing yielded yet. EVENT's replay
    # reaches the height's both blocks before TRACE's does; the consumer has the orphan's output
    # from before the restart, so CANON must be emitted.
    consensus(monkeypatch)
    a = Aligner([EVENT, TRACE], [])
    assert feed(a, EVENT, ORPHAN) == []
    assert feed(a, EVENT, CANON) == []
    assert feed(a, TRACE, ORPHAN) == []
    assert feed(a, TRACE, CANON) == [(H, CANON)]


def _merges(a, b):
    """Every merge of two sequences that keeps each one's own order."""
    n = len(a) + len(b)
    for picks in itertools.combinations(range(n), len(a)):
        picks, i, j, out = set(picks), 0, 0, []
        for k in range(n):
            if k in picks:
                out.append(a[i])
                i += 1
            else:
                out.append(b[j])
                j += 1
        yield out


def _interleavings(a, b):
    """Every merge of two sources' announcement sequences that keeps each one's own order."""
    yield from _merges([(EVENT,) + x for x in a], [(TRACE,) + y for y in b])


def _source_orders(writes):
    """Every order one source can announce `writes` ([(block_id, has_readable)], in write order)
    in: each kind in write order, the two kinds in any order against each other."""
    readable = [(b, KIND_READABLE) for b, has_readable in writes if has_readable]
    committed = [(b, KIND_COMMITTED) for b, _ in writes]
    return list(_merges(readable, committed))


def _no_replaced_block_after_its_replacement(out, chain):
    """The blocks emitted follow the write order (a subsequence of it)."""
    rest = iter(chain)
    return all(any(block_id == b for b in rest) for _, block_id in out)


def test_every_interleaving_ends_on_the_final_block(monkeypatch, capsys):
    # Each source announces the height's blocks in the order they were written, each kind in
    # order, the two kinds in any order against each other (an oversized trace block, and a
    # replay, only as COMMITTED), and the sources interleave freely. The consumer keeps whatever it
    # wrote last -- possibly before a restart, when nothing has been emitted in this process -- so
    # the last block emitted must be the final one, and something must be emitted. And a replaced
    # block is never emitted after its replacement: the consumer may run the two concurrently.
    consensus(monkeypatch)
    both, committed = True, False
    cases = [(chain, ev_kinds, tr_kinds)
             for chain in ([ORPHAN, CANON], [ORPHAN, CANON, ORPHAN])
             for ev_kinds, tr_kinds in ((both, both), (both, committed), (committed, committed))]
    cases += [([ORPHAN, CANON, ORPHAN, CANON], ev_kinds, tr_kinds)
              for ev_kinds, tr_kinds in ((both, committed), (committed, committed))]
    for chain, ev_kinds, tr_kinds in cases:
        ev_orders = _source_orders([(b, ev_kinds) for b in chain])
        tr_orders = _source_orders([(b, tr_kinds) for b in chain])
        if ev_kinds and tr_kinds and len(chain) > 2:
            # Every pair of orders here is 370k runs; one source keeps each block's two kinds
            # together, and the pairs it leaves out are just as easily swapped onto EVENT.
            tr_orders = [[(b, k) for b in chain for k in (KIND_READABLE, KIND_COMMITTED)]]
        for ev_seq in ev_orders:
            for tr_seq in tr_orders:
                for order in _interleavings(ev_seq, tr_seq):
                    a = Aligner([EVENT, TRACE], [])
                    out = []
                    for table, block_id, kind in order:
                        out += feed(a, table, block_id, kind=kind)
                    assert out and out[-1] == (H, chain[-1]), (chain, order, out)
                    assert _no_replaced_block_after_its_replacement(out, chain), (chain, order, out)
        capsys.readouterr()                  # the reorg log lines, thousands of them


def test_one_source_ends_on_the_last_committed(monkeypatch, capsys):
    # One source, every mix of blocks with and without a READABLE, every order of the two kinds;
    # also with a reconnect replaying the stream from an earlier event, and with a READABLE
    # re-published later. The last block emitted must be the one whose COMMITTED came last.
    consensus(monkeypatch)
    for chain in ([ORPHAN, CANON], [ORPHAN, CANON, ORPHAN], [ORPHAN, CANON, OTHER],
                  [ORPHAN, CANON, ORPHAN, CANON]):
        for has_readable in itertools.product((True, False), repeat=len(chain)):
            for order in _source_orders(list(zip(chain, has_readable))):
                streams = [order]
                streams += [order[:upto] + order[since:]
                            for upto in range(1, len(order) + 1) for since in range(upto)]
                streams += [order[:at] + [order[i]] + order[at:]
                            for i in range(len(order)) if order[i][1] == KIND_READABLE
                            for at in range(i + 1, len(order) + 1)]
                for stream in streams:
                    a = Aligner([EVENT], [])
                    out = []
                    for block_id, kind in stream:
                        out += feed(a, EVENT, block_id, kind=kind)
                    assert out and out[-1] == (H, chain[-1]), (chain, stream, out)
                    if all(has_readable) and stream is order:
                        assert out == [(H, b) for b in chain], (chain, order, out)
        capsys.readouterr()


def test_requires_still_hold_back_a_re_emitted_height(monkeypatch):
    con = consensus(monkeypatch, {REG: H})
    a = Aligner([EVENT], [REG])
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    con[REG] = H - 1                         # the required table was rolled back with the reorg
    feed(a, REG, "0xreg", h=H - 1)
    assert feed(a, EVENT, CANON) == []
    con[REG] = H
    assert feed(a, REG, CANON) == [(H, CANON)], "its rewrite of the height names the new block"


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
