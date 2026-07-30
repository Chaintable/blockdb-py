import threading
import time
import unittest

from blockdb._grpc_client import connection


class ConnectionCacheTest(unittest.TestCase):
    def tearDown(self) -> None:
        connection.set_channel_factory(None)

    def test_channels_are_cached_per_kind(self) -> None:
        calls = []

        def factory(kind):
            calls.append(kind)
            return object()

        connection.set_channel_factory(factory)

        first = connection.block_read_channel()
        again = connection.block_read_channel()
        other = connection.table_read_channel()

        self.assertIs(first, again)
        self.assertIsNot(first, other)
        self.assertEqual(calls, ["block_read", "table_read"])

    def test_stubs_are_cached_and_factory_change_invalidates_both_layers(
        self,
    ) -> None:
        constructed = []

        class Stub:
            def __init__(self, channel):
                self.channel = channel
                constructed.append(channel)

        first_channel = object()
        second_channel = object()
        connection.set_channel_factory(lambda _kind: first_channel)

        first = connection.get_stub("block_read", Stub)
        again = connection.get_stub("block_read", Stub)
        self.assertIs(first, again)

        connection.set_channel_factory(lambda _kind: second_channel)
        second = connection.get_stub("block_read", Stub)

        self.assertIsNot(first, second)
        self.assertIs(second.channel, second_channel)
        self.assertEqual(constructed, [first_channel, second_channel])

    def test_concurrent_first_access_constructs_one_stub(self) -> None:
        constructor_calls = 0
        constructor_lock = threading.Lock()
        ready = threading.Barrier(8)

        class Stub:
            def __init__(self, channel):
                nonlocal constructor_calls
                with constructor_lock:
                    constructor_calls += 1
                # Widen the race window so a missing cache lock is observable.
                time.sleep(0.005)
                self.channel = channel

        connection.set_channel_factory(lambda _kind: object())
        results = []

        def get_cached_stub() -> None:
            ready.wait()
            results.append(connection.get_stub("block_read", Stub))

        threads = [threading.Thread(target=get_cached_stub) for _ in range(8)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()

        self.assertEqual(constructor_calls, 1)
        self.assertEqual(len({id(stub) for stub in results}), 1)

    def test_invalidated_channels_are_closed(self) -> None:
        class Channel:
            def __init__(self):
                self.closed = False

            def close(self):
                self.closed = True

        first = Channel()
        connection.set_channel_factory(lambda _kind: first)
        self.assertIs(connection.block_read_channel(), first)

        connection.set_channel_factory(None)
        self.assertTrue(first.closed, "旧 channel 应在缓存失效时关闭，别留给 GC")

    def test_channel_without_close_is_tolerated(self) -> None:
        # factory 返回的 channel-like 不强制实现 close()（如测试替身、
        # BridgeChannel 的早期版本），失效时不能因此抛异常。
        connection.set_channel_factory(lambda _kind: object())
        connection.block_read_channel()
        connection.set_channel_factory(None)  # 不应 raise


if __name__ == "__main__":
    unittest.main()
