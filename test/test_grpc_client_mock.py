"""Smoke tests for grpc_client mock mode (blockdb-only)."""

import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

import grpc_client  # noqa: E402,F401
from grpc_client import mode  # noqa: E402
from grpc_client import blockdb as db_client  # noqa: E402
from grpc_client.blockdb import table_mock, subscribe_mock  # noqa: E402
from grpc_client.blockdb.events import L1Event, L2Event, BlockData  # noqa: E402


class GrpcClientMockSmoke(unittest.TestCase):

    def setUp(self):
        mode.set_mock(True)
        table_mock.reset()
        subscribe_mock.reset()

    def tearDown(self):
        mode.set_mock(False)
        subscribe_mock.close()

    # ---------- mode ----------

    def test_mode_switch(self):
        self.assertTrue(mode.is_mock())
        mode.set_mock(False)
        self.assertFalse(mode.is_mock())
        mode.set_mock(True)
        self.assertTrue(mode.is_mock())

    # ---------- L1 ----------

    def test_upsert_and_get_row(self):
        db_client.upsert_rows("t1", [{"row_id": "a", "v": 1}])
        got = db_client.get_row("t1", "a")
        self.assertEqual(got["v"], 1)

    def test_batch_get_and_filter(self):
        db_client.upsert_rows("t1", [
            {"row_id": "a", "v": 1},
            {"row_id": "b", "v": 2},
        ])
        rows = db_client.batch_get_rows("t1", ["a", "b", "missing"])
        self.assertEqual(len(rows), 2)
        filtered = db_client.filter_rows("t1", limit=1)
        self.assertEqual(len(filtered), 1)

    def test_scan_generator(self):
        db_client.upsert_rows("t1", [{"row_id": str(i), "v": i} for i in range(3)])
        out = list(db_client.scan("t1"))
        self.assertEqual(len(out), 3)

    def test_delete_rows(self):
        db_client.upsert_rows("t1", [{"row_id": "a", "v": 1}])
        db_client.delete_rows("t1", ["a"])
        self.assertIsNone(db_client.get_row("t1", "a"))

    # ---------- L2 ----------

    def test_upsert_block_and_read(self):
        blk = BlockData(id="blk-1", height=100, timestamp=1_700_000_000)
        db_client.upsert_block("ethereum.trace", blk, [
            {"row_id": "evt1", "from": "0xA"},
            {"row_id": "evt2", "from": "0xB"},
        ])
        rows = db_client.get_block_rows("ethereum.trace", blk)
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0]["block_id"], "blk-1")

        evt = db_client.get_event("ethereum.trace", "evt1")
        self.assertEqual(evt["from"], "0xA")
        state = db_client.get_state("ethereum.trace", "evt2")
        self.assertEqual(state["from"], "0xB")

    # ---------- Subscribe ----------

    def test_subscribe_l1_yields_pushed_events(self):
        gen = db_client.subscribe_l1(["t1"])
        subscribe_mock.push_l1(L1Event(table_id="t1", rows=[{"v": 1}], created_at=1))
        subscribe_mock.push_l1(L1Event(table_id="other", rows=[], created_at=2))
        subscribe_mock.push_l1(L1Event(table_id="t1", rows=[{"v": 2}], created_at=3))

        got = [next(gen), next(gen)]
        self.assertEqual(got[0].rows, [{"v": 1}])
        self.assertEqual(got[1].created_at, 3)

    def test_subscribe_l2_yields_blocks(self):
        gen = db_client.subscribe_l2(["ethereum.trace"])
        blk = BlockData(id="b1", height=1, timestamp=100)
        subscribe_mock.push_l2(L2Event(table_id="ethereum.trace", block=blk, created_at=1))
        ev = next(gen)
        self.assertEqual(ev.block.id, "b1")
        self.assertEqual(ev.block.height, 1)

    def test_subscribe_stops_on_close(self):
        gen = db_client.subscribe_l1(["t1"])
        collected = []

        def consume():
            for ev in gen:
                collected.append(ev)

        t = threading.Thread(target=consume)
        t.start()
        subscribe_mock.push_l1(L1Event(table_id="t1"))
        time.sleep(0.05)
        subscribe_mock.close()
        t.join(timeout=1.0)
        self.assertFalse(t.is_alive())
        self.assertEqual(len(collected), 1)


if __name__ == "__main__":
    unittest.main()
