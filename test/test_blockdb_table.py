"""Phase 2 smoke tests — blockdb.table（mock 后端）.

跑法：
    python test/test_blockdb_table.py
或
    python -m unittest test.test_blockdb_table
"""

import os
import sys
import threading
import time
import unittest

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))

from grpc_client import mode  # noqa: E402
from grpc_client.blockdb import table_mock, subscribe_mock  # noqa: E402
from grpc_client.blockdb.events import L1Event  # noqa: E402

from blockdb.table import Table, Subscribe, RowEvent  # noqa: E402


class TableApi(unittest.TestCase):

    def setUp(self):
        mode.set_mock(True)
        table_mock.reset()
        subscribe_mock.reset()

    def tearDown(self):
        subscribe_mock.close()
        mode.set_mock(False)

    def test_upsert_and_get_row(self):
        t = Table("t1")
        t.upsert_rows([{"row_id": "a", "v": 1}])
        got = t.get_row("a")
        self.assertEqual(got["v"], 1)

    def test_batch_get(self):
        t = Table("t1")
        t.upsert_rows([{"row_id": "a", "v": 1}, {"row_id": "b", "v": 2}])
        rows = t.batch_get_rows(["a", "b", "missing"])
        self.assertEqual(len(rows), 2)

    def test_filter_and_scan(self):
        t = Table("t1")
        t.upsert_rows([{"row_id": str(i), "v": i} for i in range(3)])
        self.assertEqual(len(t.filter_rows(limit=2)), 2)
        self.assertEqual(len(list(t.scan())), 3)

    def test_delete(self):
        t = Table("t1")
        t.upsert_rows([{"row_id": "a", "v": 1}])
        t.delete_rows(["a"])
        self.assertIsNone(t.get_row("a"))

    def test_meta_placeholder(self):
        with self.assertRaises(NotImplementedError):
            Table("t1").meta

    def test_repr(self):
        self.assertIn("t1", repr(Table("t1")))


class SubscribeApi(unittest.TestCase):

    def setUp(self):
        mode.set_mock(True)
        table_mock.reset()
        subscribe_mock.reset()

    def tearDown(self):
        subscribe_mock.close()
        mode.set_mock(False)

    def test_yields_row_event_type(self):
        t = Table("t1")
        sub = Subscribe(tables=[t])
        gen = sub.listen()

        subscribe_mock.push_l1(L1Event(table_id="t1", rows=[{"v": 1}], created_at=1))
        evt = next(gen)
        self.assertIsInstance(evt, RowEvent)
        self.assertEqual(evt.table_id, "t1")
        self.assertEqual(evt.rows, [{"v": 1}])
        self.assertEqual(evt.created_at, 1)

    def test_multi_table_filter(self):
        t1 = Table("t1")
        t2 = Table("t2")
        sub = Subscribe(tables=[t1, t2])
        gen = sub.listen()

        subscribe_mock.push_l1(L1Event(table_id="t1", rows=[{"v": 1}], created_at=1))
        subscribe_mock.push_l1(L1Event(table_id="other", rows=[], created_at=2))  # 过滤
        subscribe_mock.push_l1(L1Event(table_id="t2", rows=[{"v": 3}], created_at=3))

        got = [next(gen), next(gen)]
        ids = [e.table_id for e in got]
        self.assertEqual(sorted(ids), ["t1", "t2"])

    def test_string_tables_accepted(self):
        sub = Subscribe(tables=["t1"])
        gen = sub.listen()
        subscribe_mock.push_l1(L1Event(table_id="t1", rows=[], created_at=5))
        evt = next(gen)
        self.assertEqual(evt.table_id, "t1")

    def test_closes_cleanly_on_mock_close(self):
        sub = Subscribe(tables=["t1"])
        gen = sub.listen()
        collected = []

        def consume():
            for e in gen:
                collected.append(e)

        th = threading.Thread(target=consume)
        th.start()
        subscribe_mock.push_l1(L1Event(table_id="t1", rows=[], created_at=1))
        time.sleep(0.05)
        subscribe_mock.close()
        th.join(timeout=1.0)
        self.assertFalse(th.is_alive())
        self.assertEqual(len(collected), 1)


if __name__ == "__main__":
    unittest.main()
