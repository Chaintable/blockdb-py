"""对齐状态机单测。

三期把 `Aligned` 折进了 `Subscribe`，状态机搬到 `_align.Aligner`；这里的断言测的还是同一套
语义，所以只在文件顶上加一个 6 行的驱动垫片，把老的 `Aligned(sub, loose_align, strict_align)`
形状接到新的 `Aligner(tables, requires)` 上，20 条用例原样保留。

只测对齐逻辑本身，不碰网络：把模块级 `_query_consensus_height` 用 monkeypatch
换成受控桩，用 FakeSub 喂固定 `(table_id, Block)` 序列。

覆盖的语义（对应 aligned.py docstring）：
  - 单 trigger 无 depends：每个 trigger block 立即 yield
  - trigger 先到、depends 没追上：不 yield，直到 depends 推进到该高度
  - depends 推进但没有对应 trigger ready：不 yield（depends 单独不触发输出）
  - depends 推进只 judge diff 区间 (old_con, new_con] 内 ready 的高度
  - 多 loose 表：必须全部 ready 才放行
  - 同一高度只 yield 一次（去重）
  - depends 回滚（new_con < old_con）：更新内存但不重 yield、不误放
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blockdb._block_table._align as aligned_module  # noqa: E402
from blockdb import WorldStateReadyEvent  # noqa: E402
from blockdb._block_table._align import Aligner  # noqa: E402


class Aligned:
    """驱动垫片：老用例的形状，底下跑的是真的 `Aligner`。"""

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
    """按给定顺序 yield (table_id, Block) 的假订阅。"""

    def __init__(self, events):
        self._events = events

    def listen(self):
        for tid, blk in self._events:
            yield tid, blk


def blk(h):
    return WorldStateReadyEvent(block_id=f"b{h}", block_height=h, block_timestamp=str(h))


def patch_consensus(monkeypatch, values_by_table):
    """把 _query_consensus_height 换成：每次对某表调用就吐该表 list 的下一个值。

    values_by_table: {table_id: [con1, con2, ...]}，按调用顺序消费。
    """
    iters = {k: iter(v) for k, v in values_by_table.items()}

    def _fake(table_id):
        try:
            return next(iters[table_id])
        except (KeyError, StopIteration):
            return 0

    monkeypatch.setattr(aligned_module, "_query_consensus_height", _fake)


# ---------------------------------------------------------------------------
# 单 trigger，无 depends
# ---------------------------------------------------------------------------
def test_single_trigger_no_depends_yields_each_block(monkeypatch):
    patch_consensus(monkeypatch, {})
    sub = FakeSub([(EVENT, blk(100)), (EVENT, blk(101)), (EVENT, blk(102))])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100, 101, 102]


# ---------------------------------------------------------------------------
# trigger 先到、depends 还没追上 → 不 yield
# ---------------------------------------------------------------------------
def test_trigger_before_depends_caught_up_holds(monkeypatch):
    # con_height 初始为 0；只来一个 event 块，没有 depends 事件触发查询
    patch_consensus(monkeypatch, {TOKEN: [0]})
    sub = FakeSub([(EVENT, blk(100))])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = list(aligned.listen())
    assert out == []  # 100 > con_height(0)，卡住


# ---------------------------------------------------------------------------
# depends 追上后放行被 hold 的 trigger
# ---------------------------------------------------------------------------
def test_depends_catch_up_releases_pending_trigger(monkeypatch):
    # event@100 先到被 hold；随后 token 表事件让 con_height 0→100 → 放行 100
    patch_consensus(monkeypatch, {TOKEN: [100]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (TOKEN, blk(100)),   # 触发 strict 分支重新查 con_height
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


# ---------------------------------------------------------------------------
# depends 推进但没有对应 trigger ready → 不 yield
# ---------------------------------------------------------------------------
def test_depends_advance_without_trigger_yields_nothing(monkeypatch):
    patch_consensus(monkeypatch, {TOKEN: [100]})
    sub = FakeSub([(TOKEN, blk(100))])  # 只有 depends 事件，没有任何 trigger
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = list(aligned.listen())
    assert out == []


# ---------------------------------------------------------------------------
# trigger 在 depends 已就绪后才到 → 立即放行
# ---------------------------------------------------------------------------
def test_trigger_after_depends_ready_yields_immediately(monkeypatch):
    # 先来一个低高度 token 事件把 con_height 推到 200；
    # 该事件没有任何 trigger ready，不 yield。
    # 之后 event@150 到来：con_height 已是 200，150 ≤ 200 → 立即放行。
    # 两个值：第一个给 _con_of 的懒查，第二个给该事件的刷新（现在 _con_of 会先自己查一次）
    patch_consensus(monkeypatch, {TOKEN: [200, 200]})
    sub = FakeSub([
        (TOKEN, blk(200)),
        (EVENT, blk(150)),
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [150]


# ---------------------------------------------------------------------------
# depends 推进只判定 diff 区间 (old_con, new_con] 内 ready 的高度
# ---------------------------------------------------------------------------
def test_depends_only_judges_diff_interval(monkeypatch):
    # 三个 event 高度 100/150/250 全部先到、全部 hold（con=0）。
    # token 事件一次把 con 推到 0→200：只应放行 (0,200] 内 ready 的 {100,150}，
    # 250 仍 hold。
    patch_consensus(monkeypatch, {TOKEN: [200]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (EVENT, blk(150)),
        (EVENT, blk(250)),
        (TOKEN, blk(200)),
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100, 150]  # 250 > 200，不放行


# ---------------------------------------------------------------------------
# depends 两次推进，第二次接着放行剩余高度
# ---------------------------------------------------------------------------
def test_depends_second_advance_releases_remaining(monkeypatch):
    # 第一次 token 推到 200 放行 {100,150}；第二次推到 300 放行 250。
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
# 多 loose 表：必须全部 ready 才放行
# ---------------------------------------------------------------------------
def test_multi_loose_requires_all_ready(monkeypatch):
    patch_consensus(monkeypatch, {})
    sub = FakeSub([
        (EVENT, blk(100)),   # 只有 event ready → 不放
        (LOG2, blk(100)),    # log2 也 ready → 放行 100
    ])
    aligned = Aligned(sub, loose_align=[EVENT, LOG2], strict_align=[])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


def test_multi_loose_partial_then_other_height(monkeypatch):
    patch_consensus(monkeypatch, {})
    sub = FakeSub([
        (EVENT, blk(100)),
        (LOG2, blk(101)),    # 高度不一致，谁都没凑齐
        (EVENT, blk(101)),   # 现在 101 两表都 ready → 放 101
        (LOG2, blk(100)),    # 现在 100 两表都 ready → 放 100
    ])
    aligned = Aligned(sub, loose_align=[EVENT, LOG2], strict_align=[])
    out = [b.block_height for b in aligned.listen()]
    assert out == [101, 100]


# ---------------------------------------------------------------------------
# 同一高度只 yield 一次
# ---------------------------------------------------------------------------
def test_dedup_same_height_yields_once(monkeypatch):
    patch_consensus(monkeypatch, {})
    sub = FakeSub([
        (EVENT, blk(100)),
        (EVENT, blk(100)),   # 重复同高度
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


def test_dedup_with_depends_replay(monkeypatch):
    # event@100 在 con=100 时放行；之后再来一次 token 推进不应重放 100
    patch_consensus(monkeypatch, {TOKEN: [100, 150]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (TOKEN, blk(100)),   # 放行 100
        (TOKEN, blk(150)),   # con 100→150，区间 (100,150] 无 ready trigger → 不重放 100
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


# ---------------------------------------------------------------------------
# depends 回滚：new_con < old_con → 更新内存但不 judge、不误放
# ---------------------------------------------------------------------------
def test_depends_rollback_no_reyield_no_spurious(monkeypatch):
    # con 先到 200 放行 {100,150}；随后回滚到 120（new_con<old_con）→
    # 不触发 judge；之后 event@130 到来时 con 已是 120，130 > 120 → 不放。
    patch_consensus(monkeypatch, {TOKEN: [200, 120]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (EVENT, blk(150)),
        (TOKEN, blk(200)),   # con 0→200 放行 100,150
        (TOKEN, blk(120)),   # 回滚 200→120：只更新内存
        (EVENT, blk(130)),   # 130 > con(120) → hold
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100, 150]


def test_depends_rollback_then_readvance_releases(monkeypatch):
    # 回滚后再推进过 130 → 130 应被放行
    patch_consensus(monkeypatch, {TOKEN: [120, 130]})
    sub = FakeSub([
        (EVENT, blk(130)),
        (TOKEN, blk(120)),   # con 0→120：130 > 120 hold
        (TOKEN, blk(130)),   # con 120→130：区间 (120,130] 含 ready 130 → 放行
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN])
    out = [b.block_height for b in aligned.listen()]
    assert out == [130]


# ---------------------------------------------------------------------------
# 多 depends：必须每个 depends 都 ≥ h
# ---------------------------------------------------------------------------
def test_multi_depends_requires_all_caught_up(monkeypatch):
    TOKEN2 = "token.token2.eth"
    # event@100 hold；token 推到 100 但 token2 还在 0 → 仍 hold；
    # token2 也推到 100 → 放行。
    patch_consensus(monkeypatch, {TOKEN: [100], TOKEN2: [100]})
    sub = FakeSub([
        (EVENT, blk(100)),
        (TOKEN, blk(100)),    # token con→100，但 token2 还 0 → hold
        (TOKEN2, blk(100)),   # token2 con→100 → 放行
    ])
    aligned = Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN, TOKEN2])
    out = [b.block_height for b in aligned.listen()]
    assert out == [100]


if __name__ == "__main__":
    import pytest
    sys.exit(pytest.main([__file__, "-v"]))


# ---------------------------------------------------------------- start_height / _con_of
# 以下 6 个是按被删版本的测试清单重建的（原文件是 gitignore 的本地文件，没有 git 副本；
# 名字和覆盖点取自 __pycache__ 里 2026-09-16 那版编译产物，实现按 aligned.py 的语义重写）。

def test_con_seeded_from_live_query_no_dead_window(monkeypatch):
    """depends 的水位第一次就去查，不用等它自己的事件——否则查之前的 trigger 高度全被压着。"""
    calls = []

    def _q(name):
        calls.append(name)
        return 500

    monkeypatch.setattr(aligned_module, "_query_consensus_height", _q)
    sub = FakeSub([(EVENT, WorldStateReadyEvent(block_id="0x64", block_height=100, block_timestamp="t"))])
    got = [b.block_height for b in Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN]).listen()]
    assert got == [100], "depends 早就到 500 了，第一个 trigger 就该放行"
    assert calls == [TOKEN]


def test_con_of_queries_once_per_table(monkeypatch):
    """_con_of 只在第一次查，之后走内存。"""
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
    assert calls == [TOKEN], "三个 trigger 事件只该触发一次懒查"


def test_depends_start_height_lets_earlier_heights_through(monkeypatch):
    """空的 depends 表水位是 start_height - 1：起点之前的高度不归它管，直接放行。"""
    monkeypatch.setattr(aligned_module, "_query_consensus_height", lambda name: 999)
    sub = FakeSub([(EVENT, WorldStateReadyEvent(block_id="0x3e7", block_height=999, block_timestamp="t"))])
    got = [b.block_height for b in Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN]).listen()]
    assert got == [999]


def test_depends_start_height_still_holds_from_start_on(monkeypatch):
    """起点及之后的高度照样要等 depends 真的处理到。"""
    monkeypatch.setattr(aligned_module, "_query_consensus_height", lambda name: 999)
    sub = FakeSub([(EVENT, WorldStateReadyEvent(block_id="0x3e8", block_height=1000, block_timestamp="t"))])
    got = [b.block_height for b in Aligned(sub, loose_align=[EVENT], strict_align=[TOKEN]).listen()]
    assert got == [], "depends 才到 999，1000 不能放行"


def test_query_consensus_height_zero_falls_back_to_start_height(monkeypatch):
    """服务端把「还没共识」压成 0；起点不是 0 的表要翻译成 start_height - 1。"""
    monkeypatch.setattr(aligned_module, "get_consensus_height", lambda name: 0)
    monkeypatch.setattr(aligned_module, "_start_height", lambda name: 1000)
    assert aligned_module._query_consensus_height(TOKEN) == 999


def test_query_consensus_height_nonzero_ignores_start_height(monkeypatch):
    """非 0 就是真实水位，不做任何翻译。"""
    monkeypatch.setattr(aligned_module, "get_consensus_height", lambda name: 1234)
    monkeypatch.setattr(aligned_module, "_start_height",
                        lambda name: (_ for _ in ()).throw(AssertionError("不该查 start_height")))
    assert aligned_module._query_consensus_height(TOKEN) == 1234
