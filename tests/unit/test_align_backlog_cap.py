"""对齐器的囤积上限：一个 source 远远落后时不再无限囤积（address_used_chain.arb, 2026-10 OOM）。

钉住四件事：
  - 上限以内行为不变（只慢几秒的 source 照常等）
  - 超上限后囤积量不再增长，凑不齐的新高度记成区间交出去
  - 永远凑不齐的高度过宽限期后放掉：source 跳过的记成区间，落在别人订阅窗口之前的只计数
  - 区间合并 / 只交一次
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
    assert out == list(range(1, 51)), "慢一点的 source 到了，囤着的高度一个不少地放出来"
    b = a.backlog()
    assert b["held"] == 0 and b["dropped_blocks"] == 0 and a.take_dropped() == []


def test_marks_stay_under_the_cap_however_events_interleave(monkeypatch):
    """tx 先推一大串、contract 后补：已囤高度照收 contract 的标记，但总数仍不超过 held_max。"""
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
    for h in range(5_000_000, 5_020_000):        # tx/contract 在前面跑，token_transfer 一直不来
        feed(a, TX, h)
        feed(a, CON, h)
    b = a.backlog()
    assert b["held"] == 2 * 333, "囤积量停在上限（每个 source 一份 1000/3 个高度），不再随块数增长"
    assert len(a._blocks[TX]) + len(a._blocks[CON]) == b["held"]
    assert b["dropped_blocks"] == 20_000 - 333
    assert b["dropped_at_cap"] == b["dropped_blocks"]
    assert a.take_dropped() == [(5_000_333, 5_019_999)], "被丢的高度合并成一段区间"
    assert a.take_dropped() == [], "区间只交一次"


def test_held_heights_still_complete_when_over_the_cap(monkeypatch):
    no_consensus(monkeypatch)
    a = Aligner([TX, TOKEN], [], held_max=20)
    for h in range(1, 31):
        feed(a, TX, h)
    assert a.backlog()["held"] == 10
    out = [x for h in range(1, 31) for x in feed(a, TOKEN, h)]
    assert out == list(range(1, 11)), "上限内囤着的照常对齐放出"
    assert a.take_dropped() == [(11, 30)]
    # 落后的 source 在被丢高度上的通知也受上限约束；囤下的那些对面早已走过，宽限期后放掉，
    # 记成区间（这些高度确实没处理过），给新来的腾出位置
    assert a.backlog()["held"] == 10
    a._clock = lambda: 1e12
    feed(a, TOKEN, 31)
    assert a.backlog()["held"] == 1, "先清扫再判上限：31 有位置囤"
    assert a.take_dropped() == [(11, 20)]


def test_single_source_never_drops(monkeypatch):
    no_consensus(monkeypatch)
    a = Aligner([TX], [], held_max=1)
    assert [x for h in range(1, 101) for x in feed(a, TX, h)] == list(range(1, 101))
    assert a.backlog()["dropped_blocks"] == 0


def test_hopeless_height_skipped_by_a_streaming_source_is_dropped(monkeypatch):
    """token_transfer 在订阅期间跳过了 105（事件丢了 / bundle 写不发事件）：tx 的 105 永远凑不齐。"""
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
    assert a.backlog()["held"] == 2, "宽限期内不动"
    clock.t += align_module.SWEEP_S
    feed(a, TX, 112)
    b = a.backlog()
    assert b["held"] == 2, "105 放掉了（111/112 还在等 token_transfer）"
    assert a.take_dropped() == [(105, 105)]
    assert b["before_window"] == 0
    assert b["dropped_at_cap"] == 0, "source 跳过的不算「落后太多」"


def test_lagging_sources_own_events_are_let_go_but_not_recorded(monkeypatch):
    """token_transfer 还在 470 万回填，tx 早在 5.14 亿：前者的通知等不来对面，只计数不当洞。"""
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
    assert b["held"] == 2, "只剩 tx 的 514,619,000（等 token_transfer 追上来）和刚到的那一条"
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
    assert a.backlog()["held"] == 2, "所有 source 都到了、只差 requires 的高度一定会等到，不能扫掉"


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
