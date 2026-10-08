"""早读（READABLE 事件）在**原始流**上的行为 —— `listen_events()` 与重连游标。

三期把对齐折进了 `Subscribe`，所以本文件原来那几条关于 `listen()` 的用例已经换了归属：

  - 「一个块只产出一次」「先到者为准」「requires 只认 COMMITTED」
      -> test_early_read_aligned.py（对齐后的 `listen()`）
  - 「两张表同高度各算各的」
      -> 语义变了：`tables` 里列两张表现在是**与**（两张都写了该高度才放行），
         不再是各表分别产出一次。见 test_phase3_subscribe.py 的 two_sources 用例。
  - 「_RecentBlocks 窗口有界」
      -> 有界这件事搬到了对齐层（`_align._RecentHeights`），因为那里还多两个会无限长的
         按表结构；见 test_phase3_subscribe.py。

留在这里的是**跟对齐无关、只关乎原始流**的四条：两种 kind 的产出、`readiness=Committed`、
未知 kind、以及游标只跟 COMMITTED 走。

跑法：`python3 -m pytest test/test_early_read.py`。test/ 在 .gitignore 里，不进 git。
"""

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blockdb._block_table.subscribe as subscribe_module  # noqa: E402
from blockdb import Committed, RowsReady
from blockdb import Subscribe  # noqa: E402
from blockdb._grpc_client.blockdb.events import (  # noqa: E402
    BlockData, L2Event, KIND_COMMITTED, KIND_READABLE,
)

TRACE = "chain.trace.eth"


def ev(table_id, height, kind, created_at):
    return L2Event(
        table_id=table_id,
        block=BlockData(id=f"0x{height:x}", height=height, timestamp="2026-09-16T00:00:00Z"),
        created_at=created_at,
        kind=kind,
    )


def fake_stream(monkeypatch, events, record_starts=None):
    """把 subscribe_l2 换成放一遍 events 就结束的桩；每次连接的 start 记进 record_starts。"""

    def _subscribe_l2(tables, start_at=None, on_call=None, lookback=None):
        if record_starts is not None:
            record_starts.append(start_at)
        if on_call is not None:
            on_call(_FakeCall())
        yield from events

    monkeypatch.setattr(subscribe_module._client, "subscribe_l2", _subscribe_l2)


class _FakeCall:
    def cancel(self):
        pass


def drain(sub, items):
    """取 items 个产出就停，免得重连循环一直转。"""
    out = []
    gen = sub.listen_events()
    for item in gen:
        out.append(item)
        if len(out) >= items:
            break
    gen.close()
    return out


def test_both_kinds_by_default(monkeypatch):
    """早读默认开着：两种事件都产出，READABLE 先到。"""
    fake_stream(monkeypatch, [
        ev(TRACE, 100, KIND_READABLE, 1000),
        ev(TRACE, 100, KIND_COMMITTED, 1001),
    ])
    got = drain(Subscribe(tables=[TRACE]), 2)
    assert [(b.block_height, k) for _t, b, k in got] == [
        (100, KIND_READABLE),
        (100, KIND_COMMITTED),
    ]


def test_early_read_off_yields_committed_only(monkeypatch):
    fake_stream(monkeypatch, [
        ev(TRACE, 100, KIND_READABLE, 1000),
        ev(TRACE, 100, KIND_COMMITTED, 1001),
        ev(TRACE, 101, KIND_READABLE, 1002),
        ev(TRACE, 101, KIND_COMMITTED, 1003),
    ])
    got = drain(Subscribe(tables=[TRACE], readiness=Committed), 2)
    assert [(t, b.block_height, k) for t, b, k in got] == [
        (TRACE, 100, KIND_COMMITTED),
        (TRACE, 101, KIND_COMMITTED),
    ]


def test_unknown_kind_is_dropped(monkeypatch):
    """未来的新类型意味着我们没实现的语义，猜它是区块事件会让活干两遍。"""
    fake_stream(monkeypatch, [
        ev(TRACE, 100, 7, 1000),       # 未来的新类型
        ev(TRACE, 101, KIND_COMMITTED, 1001),
    ])
    got = drain(Subscribe(tables=[TRACE], readiness=RowsReady), 1)
    assert [b.block_height for _t, b, _k in got] == [101]


def test_cursor_only_follows_committed(monkeypatch):
    """READABLE 不推游标：断线重连要从上一个 COMMITTED 之后接着走。"""
    starts = []
    fake_stream(monkeypatch, [
        ev(TRACE, 100, KIND_COMMITTED, 1000),
        ev(TRACE, 101, KIND_READABLE, 1001),   # 101 的 COMMITTED 还没来，流就断了
    ], record_starts=starts)
    monkeypatch.setattr(subscribe_module, "RECONNECT_MIN_S", 0)
    monkeypatch.setattr(subscribe_module, "_fresh_enough", lambda s: s)
    drain(Subscribe(tables=[TRACE], readiness=RowsReady), 3)   # 跑到第二次连接为止
    assert starts[0] is None
    assert starts[1] == 1000, "游标应停在 100 的 COMMITTED，而不是 101 的 READABLE"
