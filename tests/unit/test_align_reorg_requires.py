"""Check C: at a height whose block was replaced, the required tables must have committed the new
block before the height is emitted again.

A consensus height says a required table is done up to H, not which block it did H for, so right
after a reorg it still counts the replaced block's results as done. Prod, BSC 139,368,267: the
transfer pipeline (requires token.token.bsc) ran the new block 30ms before the token pipeline had
even submitted it, missed the token created in that block, and lost two Transfers for good.

Pins:
  - the prod case: the replaced height waits for the required table's COMMITTED of the new block,
    which re-judges it although no consensus height moved
  - a required table already on the new block holds nothing
  - a height that only ever had one block is judged exactly as before, whatever block ids the
    required tables report there
  - every required table must have the new block; a replaced block's late COMMITTED holds it again
  - a replacement while held (never emitted) waits the same way
  - the wait is bounded: emitted anyway after REORG_REQUIRES_WAIT_S counted from when Checks A and
    B pass, with a warning; any event triggers it
  - a dual-membership table waits for its own COMMITTED of the new block
  - no requires: no state is kept
  - what is remembered of the required tables stays bounded
  - over every order of the source's two kinds and the required table's COMMITTEDs, the new block
    is never emitted before the required table committed it, is always emitted in the end, and
    the replaced block never comes after it
"""

import itertools
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import blockdb._block_table._align as align_module  # noqa: E402
from blockdb import WorldStateReadyEvent  # noqa: E402
from blockdb._block_table._align import Aligner  # noqa: E402
from blockdb._grpc_client.blockdb.events import KIND_COMMITTED, KIND_READABLE  # noqa: E402

EVENT = "chain.event.bsc"
TRACE = "chain.trace.bsc"
TOKEN = "token.token.bsc"
CONTRACT = "contract.contract.bsc"

H = 139368267
ORPHAN = "0x62fb1291"
CANON = "0xcda37346"
OTHER = "0x9a1f"


def ev(block_id, h=H):
    return WorldStateReadyEvent(block_id=block_id, block_height=h, block_timestamp="2026-12-14T21:17:48Z")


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


def test_the_prod_case_waits_for_the_required_table_to_commit_the_new_block(monkeypatch):
    consensus(monkeypatch, {TOKEN: H})
    a = Aligner([EVENT, TRACE], [TOKEN])
    feed(a, TOKEN, ORPHAN)
    assert feed(a, EVENT, ORPHAN) == []
    assert feed(a, TRACE, ORPHAN) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON) == []
    assert feed(a, TRACE, CANON) == [], "the token table still has the orphan's tokens at H"
    assert feed(a, TOKEN, CANON) == [(H, CANON)], "its COMMITTED re-judges H, consensus unchanged"
    assert H not in a._replaced and H not in a._held_since


def test_a_required_table_already_on_the_new_block_holds_nothing(monkeypatch):
    consensus(monkeypatch, {TOKEN: H})
    a = Aligner([EVENT], [TOKEN])
    feed(a, TOKEN, ORPHAN)
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    feed(a, TOKEN, CANON)
    assert feed(a, EVENT, CANON) == [(H, CANON)]


def test_a_height_with_one_block_is_judged_as_before(monkeypatch, capsys):
    # The required table's block ids are only looked at where a block was replaced: elsewhere a
    # mismatch, or none seen at all, holds nothing.
    con = consensus(monkeypatch, {TOKEN: H - 1})
    a = Aligner([EVENT], [TOKEN])
    feed(a, TOKEN, OTHER)
    assert feed(a, EVENT, CANON) == []                    # Check B, as before
    con[TOKEN] = H
    assert feed(a, TOKEN, OTHER, h=H + 5) == [(H, CANON)]
    assert feed(a, EVENT, "0xnext", h=H + 1) == []        # Check B again
    con[TOKEN] = H + 1
    assert feed(a, TOKEN, "0xelse", h=H + 1) == [(H + 1, "0xnext")]
    assert a._replaced == {}
    assert "holding" not in capsys.readouterr().out


def test_every_required_table_must_have_the_new_block(monkeypatch):
    consensus(monkeypatch, {TOKEN: H, CONTRACT: H})
    a = Aligner([EVENT], [TOKEN, CONTRACT])
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON) == []
    assert feed(a, TOKEN, CANON) == []
    assert feed(a, CONTRACT, ORPHAN) == [], "a late COMMITTED of the replaced block"
    assert feed(a, CONTRACT, CANON) == [(H, CANON)]


def test_a_late_committed_of_the_replaced_block_holds_again(monkeypatch):
    consensus(monkeypatch, {TOKEN: H, CONTRACT: H})
    a = Aligner([EVENT], [TOKEN, CONTRACT])
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    feed(a, TOKEN, CANON)
    feed(a, TOKEN, ORPHAN)                               # its last word at H is the orphan again
    assert feed(a, EVENT, CANON) == []
    assert feed(a, CONTRACT, CANON) == []
    assert feed(a, TOKEN, CANON) == [(H, CANON)]


def test_a_replacement_while_held_waits_the_same_way(monkeypatch):
    # The height was never emitted for the orphan (a second source was missing), so there is no
    # "announced again" -- the switch happens while it is held.
    consensus(monkeypatch, {TOKEN: H})
    a = Aligner([EVENT, TRACE], [TOKEN])
    feed(a, TOKEN, ORPHAN)
    assert feed(a, EVENT, ORPHAN) == []
    assert feed(a, EVENT, CANON) == []
    assert feed(a, TRACE, CANON) == [], "both sources on the new block, the token table is not"
    assert feed(a, TOKEN, CANON) == [(H, CANON)]


def test_the_wait_is_bounded_and_counted_from_when_nothing_else_holds_the_height(monkeypatch, capsys):
    con = consensus(monkeypatch, {TOKEN: H})
    clock = Clock()
    a = Aligner([EVENT], [TOKEN], clock=clock)
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    con[TOKEN] = H - 1                                   # Check B holds it first
    feed(a, TOKEN, "0xprev", h=H - 1)
    assert feed(a, EVENT, CANON) == []
    clock.t += 10 * align_module.REORG_REQUIRES_WAIT_S   # long, but on Check B: no limit runs
    assert feed(a, EVENT, "0xnext", h=H + 1) == []
    con[TOKEN] = H
    assert feed(a, TOKEN, ORPHAN) == [], "now only Check C holds it: the limit starts here"
    assert "holding it until token.token.bsc" in capsys.readouterr().out
    clock.t += align_module.REORG_REQUIRES_WAIT_S - 1
    assert feed(a, EVENT, "0xn2", h=H + 2) == []
    clock.t += 1
    assert feed(a, EVENT, "0xn3", h=H + 3) == [(H, CANON)], "any event lets the waited-out height go"
    err = capsys.readouterr().err
    assert "token.token.bsc: " + ORPHAN in err and "emitting the height anyway" in err
    assert a._replaced == {} and H not in a._held_since


def test_a_waited_out_height_still_held_by_a_source_is_judged_as_before(monkeypatch):
    consensus(monkeypatch, {TOKEN: H})
    clock = Clock()
    a = Aligner([EVENT, TRACE], [TOKEN], clock=clock)
    feed(a, EVENT, ORPHAN)
    assert feed(a, TRACE, ORPHAN) == [(H, ORPHAN)]
    feed(a, EVENT, CANON)
    assert feed(a, TRACE, CANON) == []
    clock.t += align_module.REORG_REQUIRES_WAIT_S
    assert feed(a, TRACE, OTHER) == [], "a third block restarts the wait, and EVENT is not on it"
    assert a._replaced == {H: None}
    assert feed(a, EVENT, OTHER) == []
    assert feed(a, TOKEN, OTHER) == [(H, OTHER)]


def test_a_dual_membership_table_waits_for_its_own_committed_new_block(monkeypatch):
    # Both a source and required: its READABLE of the new block marks it ready, but as a required
    # table only its COMMITTED says it has the block at H.
    consensus(monkeypatch, {CONTRACT: H})
    a = Aligner([CONTRACT], [CONTRACT])
    assert feed(a, CONTRACT, ORPHAN) == [(H, ORPHAN)]
    assert feed(a, CONTRACT, CANON, kind=KIND_READABLE) == []
    assert feed(a, CONTRACT, CANON) == [(H, CANON)]


def test_without_requires_nothing_is_kept(monkeypatch):
    consensus(monkeypatch)
    a = Aligner([EVENT], [])
    assert feed(a, EVENT, ORPHAN) == [(H, ORPHAN)]
    assert feed(a, EVENT, CANON) == [(H, CANON)]
    assert a._replaced == {} and len(a._required_blocks) == 0


def test_what_is_remembered_of_the_required_tables_stays_bounded(monkeypatch):
    consensus(monkeypatch, {TOKEN: 10 ** 9})
    a = Aligner([EVENT], [TOKEN])
    a._required_blocks_max = 3
    for h in range(10):
        feed(a, TOKEN, f"0x{h}", h=h)
    assert list(a._required_blocks) == [(TOKEN, 7), (TOKEN, 8), (TOKEN, 9)]


def _orders(source, required):
    """Every interleaving keeping each kind of the source, and the required table's COMMITTEDs, in
    write order (A before B within each)."""
    events = [("R", "A"), ("R", "B"), ("C", "A"), ("C", "B"), ("Q", "A"), ("Q", "B")]
    for order in itertools.permutations(events):
        if all(order.index((k, "A")) < order.index((k, "B")) for k in ("R", "C", "Q")):
            yield order


def test_every_order_emits_the_new_block_only_once_the_required_table_has_it(monkeypatch, capsys):
    consensus(monkeypatch, {TOKEN: H})
    blocks = {"A": ORPHAN, "B": CANON}
    orders = list(_orders(EVENT, TOKEN))
    assert len(orders) == 90
    for order in orders:
        a = Aligner([EVENT], [TOKEN])
        token_has = None
        emitted = []
        for kind, which in order:
            if kind == "Q":
                token_has = blocks[which]
                out = feed(a, TOKEN, token_has)
            else:
                out = feed(a, EVENT, blocks[which], kind=KIND_READABLE if kind == "R" else KIND_COMMITTED)
            for _, block in out:
                if block == CANON:
                    assert token_has == CANON, f"{order}: the new block emitted before the token table had it"
                emitted.append(block)
        assert emitted and emitted[-1] == CANON, f"{order}: ended on {emitted}"
        assert ORPHAN not in emitted[emitted.index(CANON):], f"{order}: the orphan after the new block: {emitted}"
        assert a._replaced == {} and H not in a._held_since, f"{order}: left held"
    capsys.readouterr()
