"""The aligner's hold cap: a source far behind the others no longer makes it hold events without
limit (which ran a process out of memory).

Pins four things:
  - under the cap nothing changes (a source a few seconds behind is waited for as before)
  - past the cap what is held stops growing, and new heights that cannot align are handed over as
    ranges
  - heights that can never align are released after a grace period: ones a source skipped become
    ranges, ones before another source's subscription window are only counted
  - ranges are merged and handed over once
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import blockdb._block_table._align as align_module  # noqa: E402
from blockdb import Subscribe, WorldStateReadyEvent  # noqa: E402
from blockdb._block_table._align import Aligner, _add_height, _merge_closest  # noqa: E402
from blockdb._grpc_client.blockdb.events import KIND_COMMITTED  # noqa: E402

TX = "chain.tx.arb"
TOKEN = "token.token_transfer.arb"
CON = "contract.contract.arb"


def blk(h):
    return WorldStateReadyEvent(block_id=f"0x{h:x}", block_height=h, block_timestamp="2026-10-14T00:00:00Z")


def feed(a, table, h):
    return [b.block_height for b in a.feed(table, blk(h), KIND_COMMITTED)]


class Clock:
    def __init__(self):
        self.t = 1000.0

    def __call__(self):
        return self.t


def no_consensus(monkeypatch):
    monkeypatch.setattr(align_module, "_query_consensus_height", lambda name: 0)


def test_below_the_cap_nothing_changes(monkeypatch):
    no_consensus(monkeypatch)
    a = Aligner([TX, TOKEN], [], held_max=100)
    for h in range(1, 51):
        assert feed(a, TX, h) == []
    assert a.backlog()["held"] == 50
    out = [x for h in range(1, 51) for x in feed(a, TOKEN, h)]
    assert out == list(range(1, 51)), "once the slower source arrives, every held height is released"
    b = a.backlog()
    assert b["held"] == 0 and b["dropped_blocks"] == 0 and a.take_dropped() == []


def test_marks_stay_under_the_cap_however_events_interleave(monkeypatch):
    """tx runs far ahead and contract catches up: held heights still take contract's marks, but the
    total never exceeds held_max."""
    no_consensus(monkeypatch)
    a = Aligner([TX, CON, TOKEN], [], held_max=900)
    for start in range(1, 20_001, 2000):
        for h in range(start, start + 2000):
            feed(a, TX, h)
        for h in range(start, start + 2000):
            feed(a, CON, h)
        assert a.backlog()["held"] <= 900


def test_over_the_cap_memory_stops_growing(monkeypatch):
    no_consensus(monkeypatch)
    a = Aligner([TX, CON, TOKEN], [], held_max=1000)
    for h in range(5_000_000, 5_020_000):        # tx/contract run ahead, token_transfer never comes
        feed(a, TX, h)
        feed(a, CON, h)
    b = a.backlog()
    assert b["held"] == 2 * 333, "held stops at the cap (1000/3 heights per source) instead of growing"
    assert len(a._blocks[TX]) + len(a._blocks[CON]) == b["held"]
    assert b["dropped_blocks"] == 20_000 - 333
    assert b["dropped_at_cap"] == b["dropped_blocks"]
    assert a.take_dropped() == [(5_000_333, 5_019_999)], "the dropped heights merge into one range"
    assert a.take_dropped() == [], "a range is handed over once"


def test_held_heights_still_complete_when_over_the_cap(monkeypatch):
    no_consensus(monkeypatch)
    a = Aligner([TX, TOKEN], [], held_max=20)
    for h in range(1, 31):
        feed(a, TX, h)
    assert a.backlog()["held"] == 10
    out = [x for h in range(1, 31) for x in feed(a, TOKEN, h)]
    assert out == list(range(1, 11)), "what was held under the cap aligns and is released as usual"
    assert a.take_dropped() == [(11, 30)]
    # the lagging source's notices for dropped heights are capped too; the ones held, long passed by
    # the others, are released after the grace period as ranges (they really were not processed),
    # making room for new ones
    assert a.backlog()["held"] == 10
    a._clock = lambda: 1e12
    feed(a, TOKEN, 31)
    assert a.backlog()["held"] == 1, "the sweep runs before the cap check, so 31 has room"
    assert a.take_dropped() == [(11, 20)]


def test_single_source_never_drops(monkeypatch):
    no_consensus(monkeypatch)
    a = Aligner([TX], [], held_max=1)
    assert [x for h in range(1, 101) for x in feed(a, TX, h)] == list(range(1, 101))
    assert a.backlog()["dropped_blocks"] == 0


def test_hopeless_height_skipped_by_a_streaming_source_is_dropped(monkeypatch):
    """token_transfer skipped 105 during the subscription (event lost / bundle writes emit none), so
    tx's 105 can never align."""
    no_consensus(monkeypatch)
    clock = Clock()
    a = Aligner([TX, TOKEN], [], clock=clock)
    for h in range(100, 111):
        feed(a, TX, h)
        if h != 105:
            feed(a, TOKEN, h)
    assert a.backlog()["held"] == 1
    clock.t += align_module.HOPELESS_GRACE_S - 1
    feed(a, TX, 111)
    assert a.backlog()["held"] == 2, "untouched within the grace period"
    clock.t += align_module.SWEEP_S
    feed(a, TX, 112)
    b = a.backlog()
    assert b["held"] == 2, "105 was released (111/112 still wait for token_transfer)"
    assert a.take_dropped() == [(105, 105)]
    assert b["before_window"] == 0
    assert b["dropped_at_cap"] == 0, "a height a source skipped is not 'too far behind'"


def test_lagging_sources_own_events_are_let_go_but_not_recorded(monkeypatch):
    """token_transfer is backfilling near 4.7M while tx is at 514M: its notices will never meet the
    others, so they are only counted, not treated as holes."""
    no_consensus(monkeypatch)
    clock = Clock()
    a = Aligner([TX, TOKEN], [], clock=clock)
    feed(a, TX, 514_619_000)
    for h in range(4_700_000, 4_700_200):
        feed(a, TOKEN, h)
    assert a.backlog()["held"] == 201
    clock.t += align_module.HOPELESS_GRACE_S + align_module.SWEEP_S
    feed(a, TOKEN, 4_700_200)
    b = a.backlog()
    assert b["held"] == 2, "only tx's 514,619,000 (waiting for token_transfer) and the newest one"
    assert b["before_window"] == 200
    assert b["dropped_blocks"] == 0 and a.take_dropped() == []


def test_height_waiting_on_requires_is_never_swept(monkeypatch):
    con = {TOKEN: 50}
    monkeypatch.setattr(align_module, "_query_consensus_height", lambda name: con[name])
    clock = Clock()
    a = Aligner([TX], [TOKEN], clock=clock)
    feed(a, TX, 100)
    clock.t += align_module.HOPELESS_GRACE_S * 10
    feed(a, TX, 101)
    assert a.backlog()["held"] == 2, "a height every source has, waiting only on requires, will come and must not be swept"


def test_dropped_ranges_merge_and_stay_bounded():
    r = []
    for h in (5, 7, 6, 1, 10, 9):
        _add_height(r, h)
    assert r == [[1, 1], [5, 7], [9, 10]]
    assert _add_height(r, 6) is False
    _merge_closest(r)
    assert r == [[1, 1], [5, 10]]


def test_subscribe_reports_the_backlog_of_its_listen(monkeypatch):
    sub = Subscribe(tables=[TX, TOKEN])
    assert sub.backlog()["held"] == 0 and sub.take_dropped() == []
    no_consensus(monkeypatch)

    def _subscribe_l2(tables, start_at=None, on_call=None, lookback=None):
        from blockdb._grpc_client.blockdb.events import BlockData, L2Event
        for h in range(1, 6):
            yield L2Event(table_id=TX, block=BlockData(id=f"0x{h:x}", height=h,
                          timestamp="2026-10-14T00:00:00Z"), created_at=h, kind=KIND_COMMITTED)
        sub.close()

    import blockdb._block_table.subscribe as subscribe_module
    monkeypatch.setattr(subscribe_module._client, "subscribe_l2", _subscribe_l2)
    assert list(sub.listen()) == []
    assert sub.backlog()["held"] == 5
    assert sub.backlog()["seen"][TX] == (1, 5)


def _listen(monkeypatch, sub, heights, held_max, table=TX):
    """Run sub.listen() over `table`'s events at `heights` with a small hold cap; returns the
    heights it emitted."""
    import functools
    import blockdb._block_table.subscribe as subscribe_module
    from blockdb._grpc_client.blockdb.events import BlockData, L2Event
    no_consensus(monkeypatch)
    monkeypatch.setattr(subscribe_module, "Aligner", functools.partial(Aligner, held_max=held_max))

    def _subscribe_l2(tables, start_at=None, on_call=None, lookback=None):
        for i, h in enumerate(heights, 1):
            yield L2Event(table_id=table, block=BlockData(id=f"0x{h:x}", height=h,
                          timestamp="2026-10-14T00:00:00Z"), created_at=i, kind=KIND_COMMITTED)
        sub.close()

    monkeypatch.setattr(subscribe_module._client, "subscribe_l2", _subscribe_l2)
    return [e.block_height for e in sub.listen()]


def test_listen_warns_on_stderr_when_it_starts_dropping(monkeypatch, capsys):
    """Nobody reads backlog(): the drops at the cap get one warning (later ones fall inside
    DROP_WARN_S), and what is emitted or dropped is unchanged."""
    sub = Subscribe(tables=[TX, TOKEN])
    assert _listen(monkeypatch, sub, range(1, 11), held_max=4) == []
    err = capsys.readouterr().err
    assert err.count("is dropping heights") == 1
    assert f"{TX} 3" in err and f"{TOKEN} none yet" in err     # as of the first drop, at height 3
    b = sub.backlog()
    assert b["dropped_at_cap"] == 8 and b["dropped_ranges"] == [(3, 10)]


def test_the_warning_repeats_only_for_new_drops(monkeypatch, capsys):
    import blockdb._block_table.subscribe as subscribe_module
    monkeypatch.setattr(subscribe_module, "DROP_WARN_S", 0)
    sub = Subscribe(tables=[TX, TOKEN])
    _listen(monkeypatch, sub, list(range(1, 11)) + [5, 6], held_max=4)   # repeats drop nothing new
    assert capsys.readouterr().err.count("is dropping heights") == 8


def test_a_caller_reading_the_drops_is_not_warned(monkeypatch, capsys):
    for read in ("backlog", "take_dropped"):
        sub = Subscribe(tables=[TX, TOKEN])
        getattr(sub, read)()
        assert _listen(monkeypatch, sub, range(1, 11), held_max=4) == []
        assert capsys.readouterr().err == ""
        assert sub.backlog()["dropped_at_cap"] == 8


def test_no_warning_below_the_cap(monkeypatch, capsys):
    sub = Subscribe(tables=[TX, TOKEN])
    _listen(monkeypatch, sub, range(1, 11), held_max=1000)
    assert capsys.readouterr().err == ""
