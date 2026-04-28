"""Mock 实现：队列驱动的假 stream（L1 行事件 / L2 block 事件共用一套机制）.

测试代码通过 push_l1 / push_l2 喂事件，subscribe_l1 / subscribe_l2 把队列
里匹配 table_id 的事件按顺序 yield 出来。队列空且 _closed=True 即停止，
否则每轮 sleep 一小下避免 busy loop。
"""

import time
from collections import deque

from blockdb._grpc_client.blockdb.events import L1Event, L2Event, BlockData

_l1_queue = deque()
_l2_queue = deque()
_closed = False
_poll_interval = 0.01


def reset():
    global _closed
    _l1_queue.clear()
    _l2_queue.clear()
    _closed = False


def close():
    """测试用：标记关闭，生成器看到空队列就退出。"""
    global _closed
    _closed = True


def push_l1(event: L1Event):
    _l1_queue.append(event)


def push_l2(event: L2Event):
    _l2_queue.append(event)


def _filter_and_yield(queue, tables):
    want = set(tables) if tables else None
    while True:
        if queue:
            ev = queue.popleft()
            if want is None or ev.table_id in want:
                yield ev
            continue
        if _closed:
            return
        time.sleep(_poll_interval)


def subscribe_l1(tables, start_at=None):
    yield from _filter_and_yield(_l1_queue, tables)


def subscribe_l2(tables, start_at=None):
    yield from _filter_and_yield(_l2_queue, tables)


__all__ = [
    "subscribe_l1", "subscribe_l2",
    "push_l1", "push_l2", "reset", "close",
    "L1Event", "L2Event", "BlockData",
]
