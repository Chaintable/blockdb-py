"""Early read under the aligned subscription (tables / requires / Aligner).

Pins two asymmetric rules that look as if they could be one, and cannot:
  - a source table takes both kinds, whichever comes first (waiting for READABLE would miss the
    oversized blocks that only ever get COMMITTED)
  - a requires table acts on COMMITTED only (only it moves the consensus height)
and the point most easily misjudged: a source acting on READABLE does **not** loosen the join.

"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blockdb._block_table.subscribe as subscribe_module  # noqa: E402
import blockdb._block_table._align as align_module  # noqa: E402
from blockdb import Committed, RowsReady
from blockdb import Subscribe, WorldStateReadyEvent  # noqa: E402
from blockdb._block_table._align import Aligner  # noqa: E402
from blockdb._grpc_client.blockdb.events import (  # noqa: E402
    BlockData, L2Event, KIND_COMMITTED, KIND_READABLE,
)

TRACE = "chain.trace.eth"
TOKEN = "token.token_transfer.eth"


def blk(h):
    return WorldStateReadyEvent(block_id=f"0x{h:x}", block_height=h, block_timestamp="2026-09-17T00:00:00Z")


def ev(table_id, height, kind, created_at):
    return L2Event(
        table_id=table_id,
        block=BlockData(id=f"0x{height:x}", height=height, timestamp="2026-09-17T00:00:00Z"),
        created_at=created_at,
        kind=kind,
    )


def fake_stream(monkeypatch, events):
    def _subscribe_l2(tables, start_at=None, on_call=None, lookback=None):
        if on_call is not None:
            on_call(_FakeCall())
        yield from events

    monkeypatch.setattr(subscribe_module._client, "subscribe_l2", _subscribe_l2)


class _FakeCall:
    def cancel(self):
        pass


def stub_consensus(monkeypatch, heights, calls=None):
    def _q(name):
        if calls is not None:
            calls.append(name)
        return heights[name]

    monkeypatch.setattr(align_module, "_query_consensus_height", _q)


def take(gen, n):
    out = []
    for item in gen:
        out.append(item)
        if len(out) >= n:
            break
    gen.close()
    return out


# ---------------------------------------------------------------- Aligner

def test_source_takes_whichever_kind_arrives_first(monkeypatch):
    stub_consensus(monkeypatch, {})
    a = Aligner([TRACE], [])
    assert [b.block_height for b in a.feed(TRACE, blk(100), KIND_READABLE)] == [100]
    assert [b.block_height for b in a.feed(TRACE, blk(100), KIND_COMMITTED)] == [], "a height is emitted once"
    assert [b.block_height for b in a.feed(TRACE, blk(101), KIND_COMMITTED)] == [101], "an oversized block has only COMMITTED and still goes through"


def test_second_announcement_leaves_nothing_held(monkeypatch):
    """Every block is announced twice: an emitted height arriving again must not be recorded in
    _ready / _blocks (that would leak one entry per block, never cleared)."""
    stub_consensus(monkeypatch, {})
    a = Aligner([TRACE], [])
    for h in range(1, 1001):
        list(a.feed(TRACE, blk(h), KIND_READABLE))
        list(a.feed(TRACE, blk(h), KIND_COMMITTED))
    assert a._ready[TRACE] == set()
    assert a._blocks[TRACE] == {}


def test_dual_membership_still_refreshes_watermark_after_emit(monkeypatch):
    """A table in both lists: after its height was emitted, its COMMITTED must still refresh the
    consensus watermark (only the source-side mark is skipped)."""
    con = {TRACE: 100}
    calls = []
    stub_consensus(monkeypatch, con, calls)
    a = Aligner([TRACE, TOKEN], [TRACE])
    list(a.feed(TOKEN, blk(100), KIND_COMMITTED))
    assert [b.block_height for b in a.feed(TRACE, blk(100), KIND_READABLE)] == [100]
    con[TRACE] = 101
    n = len(calls)
    assert [b.block_height for b in a.feed(TRACE, blk(100), KIND_COMMITTED)] == []
    assert len(calls) == n + 1, "a repeated COMMITTED still reads the consensus height"
    assert a._con_height[TRACE] == 101
    assert a._ready[TRACE] == set() and a._ready[TOKEN] == set()


def test_required_acts_on_committed_only(monkeypatch):
    calls = []
    stub_consensus(monkeypatch, {TOKEN: 100}, calls)
    a = Aligner([TRACE], [TOKEN])
    list(a.feed(TOKEN, blk(100), KIND_READABLE))
    assert calls == [], "a requires table's READABLE must not read the consensus height"
    list(a.feed(TOKEN, blk(100), KIND_COMMITTED))
    assert calls == [TOKEN, TOKEN], "one lazy lookup + one refresh"


def test_early_source_does_not_relax_the_join(monkeypatch):
    """A source acting on READABLE never lets out a height its requires has not reached."""
    con = {TOKEN: 99}
    stub_consensus(monkeypatch, con)
    a = Aligner([TRACE], [TOKEN])
    assert [b.block_height for b in a.feed(TRACE, blk(100), KIND_READABLE)] == [], \
        "requires is only at 99, so 100 is held"
    con[TOKEN] = 100
    assert [b.block_height for b in a.feed(TOKEN, blk(100), KIND_COMMITTED)] == [100], \
        "released once requires catches up"


def test_feed_defaults_to_committed(monkeypatch):
    """A caller passing no kind (an old stream, a test double) is read as COMMITTED."""
    calls = []
    stub_consensus(monkeypatch, {TOKEN: 100}, calls)
    a = Aligner([TRACE], [TOKEN])
    list(a.feed(TOKEN, blk(100)))
    assert calls == [TOKEN, TOKEN]


# ---------------------------------------------------------------- Subscribe

def test_early_read_defaults_on():
    assert Subscribe(tables=TRACE).readiness is RowsReady


def test_listen_emits_on_the_early_event(monkeypatch):
    """listen() releases on READABLE rather than waiting for COMMITTED."""
    stub_consensus(monkeypatch, {})
    fake_stream(monkeypatch, [
        ev(TRACE, 100, KIND_READABLE, 1000),
        ev(TRACE, 100, KIND_COMMITTED, 1001),
        ev(TRACE, 101, KIND_READABLE, 1002),
    ])
    got = take(Subscribe(tables=TRACE).listen(), 2)
    assert [b.block_height for b in got] == [100, 101]


def test_listen_emits_each_height_once(monkeypatch):
    stub_consensus(monkeypatch, {})
    fake_stream(monkeypatch, [
        ev(TRACE, 100, KIND_READABLE, 1000),
        ev(TRACE, 100, KIND_COMMITTED, 1001),
        ev(TRACE, 100, KIND_COMMITTED, 1002),   # upstream re-published it
        ev(TRACE, 101, KIND_COMMITTED, 1003),
    ])
    got = take(Subscribe(tables=TRACE).listen(), 2)
    assert [b.block_height for b in got] == [100, 101]


def test_early_read_off_waits_for_committed(monkeypatch):
    stub_consensus(monkeypatch, {})
    fake_stream(monkeypatch, [
        ev(TRACE, 100, KIND_READABLE, 1000),
        ev(TRACE, 101, KIND_COMMITTED, 1001),
    ])
    got = take(Subscribe(tables=TRACE, readiness=Committed).listen(), 1)
    assert [b.block_height for b in got] == [101], "with early read off, 100's READABLE is dropped"


def test_readiness_rejects_non_enum():
    import pytest
    from blockdb import Readiness
    assert Readiness.RowsReady is RowsReady and Readiness.Committed is Committed
    for bad in (True, False, "committed", None):
        with pytest.raises(TypeError):
            Subscribe(tables=TRACE, readiness=bad)
    with pytest.raises(TypeError):
        Subscribe(tables=TRACE, early_read=False)   # the old name is gone
