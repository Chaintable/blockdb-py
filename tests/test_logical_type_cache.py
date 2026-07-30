from __future__ import annotations

import unittest

from blockdb import _logical_type


class LogicalTypeCacheTest(unittest.TestCase):
    def setUp(self) -> None:
        _logical_type._resolve_cached.cache_clear()

    def tearDown(self) -> None:
        _logical_type._resolve_cached.cache_clear()

    def test_cache_is_bounded_for_distinct_raw_type_strings(self) -> None:
        max_size = _logical_type._LOGICAL_TYPE_CACHE_MAX_SIZE

        for width in range(max_size * 2):
            restorer = _logical_type.resolve_restorer(f"varchar({width})")
            self.assertEqual(restorer("value"), "value")

        cache_info = _logical_type._resolve_cached.cache_info()
        self.assertEqual(cache_info.maxsize, max_size)
        self.assertEqual(cache_info.currsize, max_size)

    def test_repeated_type_uses_cached_restorer(self) -> None:
        first = _logical_type.resolve_restorer("timestamp(3)")
        second = _logical_type.resolve_restorer("timestamp(3)")

        self.assertIs(first, second)
        cache_info = _logical_type._resolve_cached.cache_info()
        self.assertEqual(cache_info.misses, 1)
        self.assertEqual(cache_info.hits, 1)


if __name__ == "__main__":
    unittest.main()
