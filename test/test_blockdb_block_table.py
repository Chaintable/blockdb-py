"""Phase 3 smoke tests — blockdb.block_table（mock 后端）."""

import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from grpc_client import mode  # noqa: E402
from grpc_client.blockdb import table_mock, subscribe_mock  # noqa: E402
from grpc_client.blockdb.events import L2Event, BlockData  # noqa: E402

from blockdb.block_table import (  # noqa: E402
    BlockTable, Block, Subscribe, Aligned,
)


def _bd(h, bid=None, ts=None):
    return BlockData(id=bid or f"blk-{h}", height=h, timestamp=ts or h * 10)


class BlockTableApi(unittest.TestCase):

    def setUp(self):
        mode.set_mock(True)
        table_mock.reset()
        subscribe_mock.reset()

    def tearDown(self):
        subscribe_mock.close()
        mode.set_mock(False)

    def test_upsert_block_and_read(self):
        t = BlockTable("ethereum.trace")
        blk = Block(id="b1", height=100, timestamp=1700000000)
        t.upsert_block(blk, [{"row_id": "evt1", "from": "0xA"}])
        rows = t.get_block_rows(blk)
        self.assertEqual(len(rows), 1)
        self.assertEqual(t.get_event("evt1")["from"], "0xA")
        self.assertEqual(t.get_state("evt1")["from"], "0xA")

    def test_meta_placeholder(self):
        with self.assertRaises(NotImplementedError):
            BlockTable("x").meta


class SubscribeL2(unittest.TestCase):

    def setUp(self):
        mode.set_mock(True)
        table_mock.reset()
        subscribe_mock.reset()

    def tearDown(self):
        subscribe_mock.close()
        mode.set_mock(False)

    def test_yields_table_id_and_block(self):
        t = BlockTable("ethereum.trace")
        sub = Subscribe(tables=[t])
        gen = sub.listen()
        subscribe_mock.push_l2(L2Event(
            table_id="ethereum.trace", block=_bd(100), created_at=1,
        ))
        tid, blk = next(gen)
        self.assertEqual(tid, "ethereum.trace")
        self.assertIsInstance(blk, Block)
        self.assertEqual(blk.height, 100)
        self.assertEqual(blk.id, "blk-100")

    def test_multi_table_filter(self):
        sub = Subscribe(tables=["a", "b"])
        gen = sub.listen()
        subscribe_mock.push_l2(L2Event(table_id="a", block=_bd(1), created_at=1))
        subscribe_mock.push_l2(L2Event(table_id="other", block=_bd(2), created_at=2))
        subscribe_mock.push_l2(L2Event(table_id="b", block=_bd(3), created_at=3))
        got = [next(gen), next(gen)]
        self.assertEqual({tid for tid, _ in got}, {"a", "b"})


class AlignedLogic(unittest.TestCase):

    def setUp(self):
        mode.set_mock(True)
        table_mock.reset()
        subscribe_mock.reset()

    def tearDown(self):
        subscribe_mock.close()
        mode.set_mock(False)

    def _consume_n(self, gen, n, timeout=1.0):
        """从线程里异步消费 gen 的前 n 条结果，返回 list[Block]。"""
        got = []
        done = threading.Event()

        def run():
            try:
                for _ in range(n):
                    got.append(next(gen))
            finally:
                done.set()

        t = threading.Thread(target=run, daemon=True)
        t.start()
        return got, done, t

    def test_all_loose_aligned_at_common_height(self):
        trace = BlockTable("trace")
        event = BlockTable("event")
        sub = Subscribe(tables=[trace, event])
        aligned = Aligned(sub, loose_align=[trace, event])

        got, done, _ = self._consume_n(aligned.listen(), 1)
        subscribe_mock.push_l2(L2Event(table_id="trace", block=_bd(100), created_at=1))
        subscribe_mock.push_l2(L2Event(table_id="event", block=_bd(100), created_at=2))
        done.wait(timeout=1.0)
        self.assertTrue(done.is_set())
        self.assertEqual(len(got), 1)
        self.assertEqual(got[0].height, 100)

    def test_loose_held_back_by_strict_consensus(self):
        # trace (loose)=18000001；token (strict) 共识 18000000 → diff 不包含 18000001，不 yield
        # 共识推到 18000001 后再来一次 token 事件 → diff 包含 18000001，yield
        trace = BlockTable("trace")
        token = BlockTable("token")
        sub = Subscribe(tables=[trace, token])
        aligned = Aligned(sub, loose_align=[trace], strict_align=[token])

        table_mock.upsert_rows("token.height",
                               [{"row_id": "0", "start": 0, "end": 18000000}])
        got, done, _ = self._consume_n(aligned.listen(), 1)

        subscribe_mock.push_l2(L2Event(table_id="trace", block=_bd(18000001), created_at=1))
        subscribe_mock.push_l2(L2Event(table_id="token", block=_bd(18000001), created_at=2))
        time.sleep(0.1)
        self.assertEqual(len(got), 0)

        table_mock.upsert_rows("token.height",
                               [{"row_id": "0", "start": 0, "end": 18000001}])
        subscribe_mock.push_l2(L2Event(table_id="token", block=_bd(18000001), created_at=3))
        done.wait(timeout=1.0)
        self.assertTrue(done.is_set())
        self.assertEqual(got[0].height, 18000001)

    def test_depends_advance_emits_batch(self):
        # 三个 trigger 高度 10/11/12 先到，token 共识从 0 跳到 12 → 批量 yield 10,11,12
        trace = BlockTable("trace")
        token = BlockTable("token")
        sub = Subscribe(tables=[trace, token])
        aligned = Aligned(sub, loose_align=[trace], strict_align=[token])

        got, done, _ = self._consume_n(aligned.listen(), 3)

        subscribe_mock.push_l2(L2Event(table_id="trace", block=_bd(10), created_at=1))
        subscribe_mock.push_l2(L2Event(table_id="trace", block=_bd(11), created_at=2))
        subscribe_mock.push_l2(L2Event(table_id="trace", block=_bd(12), created_at=3))
        time.sleep(0.05)
        self.assertEqual(len(got), 0)  # 共识未到，全部按住

        table_mock.upsert_rows("token.height",
                               [{"row_id": "0", "start": 0, "end": 12}])
        subscribe_mock.push_l2(L2Event(table_id="token", block=_bd(12), created_at=4))
        done.wait(timeout=1.0)
        self.assertTrue(done.is_set())
        self.assertEqual([b.height for b in got], [10, 11, 12])

    def test_depends_rollback_no_emit(self):
        # 共识 100 → yield 50；共识回滚到 30 后 trigger@60 不应 yield（A 通过 B 不通过）
        trace = BlockTable("trace")
        token = BlockTable("token")
        sub = Subscribe(tables=[trace, token])
        aligned = Aligned(sub, loose_align=[trace], strict_align=[token])

        table_mock.upsert_rows("token.height",
                               [{"row_id": "0", "start": 0, "end": 100}])
        got, done, _ = self._consume_n(aligned.listen(), 1)
        subscribe_mock.push_l2(L2Event(table_id="trace", block=_bd(50), created_at=1))
        subscribe_mock.push_l2(L2Event(table_id="token", block=_bd(50), created_at=2))
        done.wait(timeout=1.0)
        self.assertEqual(got[0].height, 50)

        # 回滚共识到 30，再来 trace@60 —— B 检查 60 > 30 失败，不 yield
        table_mock.upsert_rows("token.height",
                               [{"row_id": "0", "start": 0, "end": 30}])
        subscribe_mock.push_l2(L2Event(table_id="token", block=_bd(50), created_at=3))  # 触发查询，更新内存到 30
        time.sleep(0.05)
        subscribe_mock.push_l2(L2Event(table_id="trace", block=_bd(60), created_at=4))
        time.sleep(0.05)
        self.assertEqual(len(got), 1)  # 仍然只有 50

    def test_unknown_table_ignored(self):
        trace = BlockTable("trace")
        sub = Subscribe(tables=["trace", "other"])
        aligned = Aligned(sub, loose_align=[trace])

        got, done, _ = self._consume_n(aligned.listen(), 1)
        subscribe_mock.push_l2(L2Event(table_id="other", block=_bd(50), created_at=1))
        subscribe_mock.push_l2(L2Event(table_id="trace", block=_bd(60), created_at=2))
        done.wait(timeout=1.0)
        self.assertTrue(done.is_set())
        self.assertEqual(got[0].height, 60)

    def test_no_yield_until_all_aligned(self):
        a = BlockTable("a")
        b = BlockTable("b")
        sub = Subscribe(tables=[a, b])
        aligned = Aligned(sub, loose_align=[a, b])

        got, done, _ = self._consume_n(aligned.listen(), 1)
        subscribe_mock.push_l2(L2Event(table_id="a", block=_bd(10), created_at=1))
        time.sleep(0.05)
        self.assertEqual(len(got), 0)  # b 未到，不 yield
        subscribe_mock.push_l2(L2Event(table_id="b", block=_bd(10), created_at=2))
        done.wait(timeout=1.0)
        self.assertEqual(got[0].height, 10)


if __name__ == "__main__":
    unittest.main()
