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


# ---------------------------------------------------------------- 参数归一化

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
    """双重身份表订阅两次只会拿到每个事件的重复副本。"""
    s = Subscribe(tables=["a.op", "b.op"], requires=["b.op", "c.op"])
    assert s._table_ids() == ["a.op", "b.op", "c.op"]


def test_a_non_table_is_reported_at_construction():
    with pytest.raises(TypeError, match="requires"):
        Subscribe(tables="t", requires=[123])


# ---------------------------------------------------------------- 对齐规则

@pytest.fixture
def consensus(monkeypatch):
    """把共识高度查询换成可控的字典。"""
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
    assert list(a.feed("s1", blk(7))) == []          # 只有一张表就绪
    assert [b.block_height for b in a.feed("s2", blk(7))] == [7]


def test_requires_holds_a_height_back_until_consensus_reaches_it(consensus):
    consensus["dep"] = 5
    a = _align.Aligner(["s"], ["dep"])
    assert list(a.feed("s", blk(9))) == []            # 9 > 共识 5，压住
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
    """既是来源又是依赖：只走一条分支的话，要么共识水位永远 0、要么没有候选高度。"""
    consensus["t"] = 4
    a = _align.Aligner(["t"], ["t"])
    assert [b.block_height for b in a.feed("t", blk(4))] == [4]


def test_no_source_table_is_rejected():
    with pytest.raises(ValueError, match="at least one table"):
        _align.Aligner([], ["dep"])


def test_undeclared_tables_are_ignored(consensus):
    a = _align.Aligner(["s"], [])
    assert list(a.feed("somewhere.else", blk(1))) == []


# ---------------------------------------------------------------- 流的真实形状

def test_a_repeated_block_is_emitted_only_once(consensus):
    """prod 实测：同一个块同一个 block_id 会重发好几次（created_at 差几十秒）。"""
    a = _align.Aligner(["s"], [])
    assert [b.block_height for b in a.feed("s", blk(10))] == [10]
    assert list(a.feed("s", blk(10))) == []
    assert list(a.feed("s", blk(10))) == []


def test_out_of_order_heights_are_all_emitted(consensus):
    """prod 实测回放顺序：352, 354, 353, 355 —— 乱序，但一个都不能丢。"""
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


# ---------------------------------------------------------------- 起点与游标

class _Recorder:
    """记下每次 subscribe_l2 收到的 start_at / lookback。"""

    def __init__(self, events=()):
        self.calls = []
        self.events = list(events)

    def subscribe_l2(self, tables, start_at=None, on_call=None, lookback=None):
        self.calls.append({"tables": list(tables), "start_at": start_at, "lookback": lookback})
        for ev in self.events:
            yield ev


class _WireBlock:
    """线上的 BlockData 形状（id / height / timestamp）——公开事件类的字段名是
    block_id / block_height / block_timestamp，两者不能混用。"""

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
    """回放窗口只在第一次连接用；之后重连必须从游标续，否则每次重连都把整段重发一遍。"""
    import time

    import blockdb._block_table.subscribe as m
    fresh = int(time.time()) - 60        # 游标会被 CURSOR_MAX_AGE_S 夹到窗口内，用个新鲜的
    rec = _Recorder([_Ev("t", 5, fresh)])
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t", lookback=42)

    # 这里不能用 close()：close() 是「别再订阅了」，之后 listen 直接返回。重连的形状是消费方
    # 跳出循环（或流断掉），Subscribe 保持可用。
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
    _drain(sub, 1)                       # 内部调了 close()
    assert list(sub.listen_events()) == []


def test_lookback_zero_means_live_only(monkeypatch):
    import blockdb._block_table.subscribe as m
    rec = _Recorder([_Ev("t", 5, 1000)])
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t", lookback=0)
    _drain(sub, 1)
    assert rec.calls[0]["lookback"] == 0


def test_listen_aligns_while_listen_events_does_not(monkeypatch, consensus):
    """listen() 出对齐后的 WorldStateReadyEvent；listen_events() 出原始的按表事件。"""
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
    assert aligned == [1]                       # 高度 2 只有 s1 有，压住

    sub2 = Subscribe(tables=["s1", "s2"])
    raw = _drain(sub2, 3)
    assert [(t, b.block_height) for t, b, _k in raw] == [("s1", 1), ("s2", 1), ("s1", 2)]


def test_a_source_block_announced_twice_is_emitted_once(monkeypatch, consensus):
    """source 表按先到者为准放行（READABLE 也算），但同一个高度只吐一次。
    requires 侧只认 COMMITTED —— 那条不对称规则在 test_early_read_aligned.py 里单独钉。"""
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


# ---------------------------------------------------------------- 公开面

def test_aligned_is_gone():
    import blockdb
    assert not hasattr(blockdb, "Aligned")
    assert "Aligned" not in blockdb.__all__


# ------------------------------------------------- 被拒绝时：报错 vs 悄悄降级

class _Rejecting:
    """第一次连接就被服务端以 INVALID_ARGUMENT 拒掉。"""

    def __init__(self):
        self.calls = []

    def subscribe_l2(self, tables, start_at=None, on_call=None, lookback=None):
        self.calls.append({"start_at": start_at, "lookback": lookback})
        raise _fake_invalid_argument()
        yield  # pragma: no cover - 让它是个生成器


_REJECTION = "lookback 5000 ... beyond the 1h0m0s subscribe.max_lookback"


def _fake_invalid_argument():
    """真 grpc 错误的 str() 带 details；这里照做，否则测不出报文有没有透出去。"""
    import grpc

    class _E(grpc.RpcError):
        def code(self):
            return grpc.StatusCode.INVALID_ARGUMENT

        def details(self):
            return _REJECTION

        def __str__(self):
            return f"status = INVALID_ARGUMENT\n\tdetails = {_REJECTION!r}"

    return _E()


def test_a_rejected_lookback_raises_instead_of_silently_going_live_only(monkeypatch):
    """用户点名要最近 N 块，服务端说给不了——必须让他知道，而不是换成一个别的订阅。"""
    import blockdb._block_table.subscribe as m
    rec = _Rejecting()
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t", lookback=5000)
    with pytest.raises(Exception) as excinfo:
        next(sub.listen_events())
    assert "max_lookback" in str(excinfo.value)
    assert len(rec.calls) == 1               # 没有偷偷重试


def test_a_rejected_cursor_does_drop_to_live_only(monkeypatch):
    """游标是内部的：断线超过一小时后它必然被拒，这时降级成只听新块是对的，
    中间的洞由回填补。"""
    import blockdb._block_table.subscribe as m
    rec = _Rejecting()
    monkeypatch.setattr(m, "_client", rec)
    sub = Subscribe(tables="t", lookback=0)
    sub._cursor = 1_000_000_000              # 装作已经收过事件
    gen = sub.listen_events()
    t = threading.Thread(target=lambda: [x for x in gen], daemon=True)
    t.start()
    time.sleep(0.3)
    sub.close()
    t.join(timeout=3)
    assert rec.calls[0]["start_at"] is not None   # 第一次带着游标
    assert sub._cursor is None                    # 被拒后丢掉游标


# ---------------------------------------------------- 长跑不涨（#62 的有界窗口）

def test_the_emitted_height_window_is_bounded(consensus):
    """订阅是长驻的，记「已产出」的集合无界就是慢性泄漏。#62 在 listen() 上修过一次，
    对齐把它接手过来——而且对齐这边还多两个按表结构要一起管。"""
    from blockdb._block_table._align import _RecentHeights

    seen = _RecentHeights(keep=3)
    for h in (1, 2, 3):
        seen.add(h)
    assert 1 in seen
    seen.add(4)
    assert 1 not in seen and 4 in seen      # 最老的被挤出去
    assert len(seen._seen) == 3


def test_a_yielded_height_stops_being_held_per_table(consensus):
    """高度吐出去之后，按表存的 ready 集合和 block 字典都要放手，否则它们才是真正的泄漏。"""
    a = _align.Aligner(["s1", "s2"], [])
    list(a.feed("s1", blk(5)))
    assert 5 in a._ready["s1"] and 5 in a._blocks["s1"]    # 还没对齐，留着
    out = [b.block_height for b in a.feed("s2", blk(5))]
    assert out == [5]
    for t in ("s1", "s2"):
        assert 5 not in a._ready[t] and 5 not in a._blocks[t]


def test_a_repeat_after_pruning_is_still_not_re_emitted(consensus):
    """剪枝之后同一个高度再来一次，不能因为 ready 被清掉就重新吐一遍。"""
    a = _align.Aligner(["s"], [])
    assert [b.block_height for b in a.feed("s", blk(9))] == [9]
    assert list(a.feed("s", blk(9))) == []
