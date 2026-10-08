"""早读在「订阅即对齐」这套结构下的行为（本分支形状：tables / requires / Aligner）。

钉死两条不对称规则——它们看着像可以简化成一条，但都不能：
  - source 表：两种事件都收，先到者为准（只等 COMMITTED 会漏掉超大块）
  - requires 表：只认 COMMITTED（只有它推共识高度）
以及最容易被误判的一点：source 侧吃 READABLE **不会**让 join 放水。

跑法：`python3 -m pytest test/test_early_read_aligned.py`。test/ 在 .gitignore 里，不进 git。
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
    assert [b.block_height for b in a.feed(TRACE, blk(100), KIND_COMMITTED)] == [], "同一高度不能吐两次"
    assert [b.block_height for b in a.feed(TRACE, blk(101), KIND_COMMITTED)] == [101], "超大块只有 COMMITTED，也要放行"


def test_second_announcement_leaves_nothing_held(monkeypatch):
    """每块两次通知：已吐出的高度第二次来时不能再记进 _ready/_blocks（否则每块漏一条，永不清）。"""
    stub_consensus(monkeypatch, {})
    a = Aligner([TRACE], [])
    for h in range(1, 1001):
        list(a.feed(TRACE, blk(h), KIND_READABLE))
        list(a.feed(TRACE, blk(h), KIND_COMMITTED))
    assert a._ready[TRACE] == set()
    assert a._blocks[TRACE] == {}


def test_dual_membership_still_refreshes_watermark_after_emit(monkeypatch):
    """两栖表：高度已吐过，它的 COMMITTED 仍要刷新共识水位（跳过的只是 source 侧的标记）。"""
    con = {TRACE: 100}
    calls = []
    stub_consensus(monkeypatch, con, calls)
    a = Aligner([TRACE, TOKEN], [TRACE])
    list(a.feed(TOKEN, blk(100), KIND_COMMITTED))
    assert [b.block_height for b in a.feed(TRACE, blk(100), KIND_READABLE)] == [100]
    con[TRACE] = 101
    n = len(calls)
    assert [b.block_height for b in a.feed(TRACE, blk(100), KIND_COMMITTED)] == []
    assert len(calls) == n + 1, "重复的 COMMITTED 也要查一次共识高度"
    assert a._con_height[TRACE] == 101
    assert a._ready[TRACE] == set() and a._ready[TOKEN] == set()


def test_required_acts_on_committed_only(monkeypatch):
    calls = []
    stub_consensus(monkeypatch, {TOKEN: 100}, calls)
    a = Aligner([TRACE], [TOKEN])
    list(a.feed(TOKEN, blk(100), KIND_READABLE))
    assert calls == [], "requires 表的 READABLE 不该去查共识高度"
    list(a.feed(TOKEN, blk(100), KIND_COMMITTED))
    assert calls == [TOKEN, TOKEN], "一次懒初始化 + 一次刷新"


def test_early_source_does_not_relax_the_join(monkeypatch):
    """核心：source 侧吃 READABLE 不会让 requires 没跟上的高度漏出去。"""
    con = {TOKEN: 99}
    stub_consensus(monkeypatch, con)
    a = Aligner([TRACE], [TOKEN])
    assert [b.block_height for b in a.feed(TRACE, blk(100), KIND_READABLE)] == [], \
        "requires 才到 99，100 不能放行"
    con[TOKEN] = 100
    assert [b.block_height for b in a.feed(TOKEN, blk(100), KIND_COMMITTED)] == [100], \
        "requires 跟上之后才放行"


def test_feed_defaults_to_committed(monkeypatch):
    """不传 kind 的调用方（老的流 / 测试替身）按 COMMITTED 处理。"""
    calls = []
    stub_consensus(monkeypatch, {TOKEN: 100}, calls)
    a = Aligner([TRACE], [TOKEN])
    list(a.feed(TOKEN, blk(100)))
    assert calls == [TOKEN, TOKEN]


# ---------------------------------------------------------------- Subscribe

def test_early_read_defaults_on():
    assert Subscribe(tables=TRACE).readiness is RowsReady


def test_listen_emits_on_the_early_event(monkeypatch):
    """listen() 要按 READABLE 放行，而不是等到 COMMITTED。"""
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
        ev(TRACE, 100, KIND_COMMITTED, 1002),   # 上游重发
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
    assert [b.block_height for b in got] == [101], "关掉早读时 100 的 READABLE 该被丢掉"


def test_readiness_rejects_non_enum():
    import pytest
    from blockdb import Readiness
    assert Readiness.RowsReady is RowsReady and Readiness.Committed is Committed
    for bad in (True, False, "committed", None):
        with pytest.raises(TypeError):
            Subscribe(tables=TRACE, readiness=bad)
    with pytest.raises(TypeError):
        Subscribe(tables=TRACE, early_read=False)   # the old name is gone
