"""L1 Table — blockDB row-level table.

薄包装：所有方法 delegate 到 `grpc_client.blockdb` dispatcher，
保持 grpc_client 层不感知上层语义。
"""

from blockdb._grpc_client import blockdb as _client


class Table:
    def __init__(self, name: str):
        self.name = name

    def __repr__(self):
        return f"Table({self.name!r})"

    def get_row(self, row_id):
        return _client.get_row(self.name, row_id)

    def batch_get_rows(self, row_ids):
        return _client.batch_get_rows(self.name, row_ids)

    def filter_rows(self, filters: str = "", order_by: str = "",
                    limit: int = 0, offset: int = 0):
        return _client.filter_rows(self.name, filters, order_by, limit, offset)

    def scan(self, by_column: str = "", range_start=None, range_end=None,
             filters: str = "", columns_to_get=None) -> list:
        """Buffered scan：一次性拉完，回 list[dict]。大表用 scan_iter。"""
        return _client.scan(self.name, by_column, range_start, range_end,
                            filters, columns_to_get)

    def scan_iter(self, by_column: str = "", range_start=None, range_end=None,
                  filters: str = "", columns_to_get=None):
        """Streaming scan：generator，逐行 yield。"""
        return _client.scan_iter(self.name, by_column, range_start, range_end,
                                  filters, columns_to_get)

    def upsert_rows(self, rows, sync: bool = False):
        return _client.upsert_rows(self.name, rows, sync)

    def delete_rows(self, row_ids, sync: bool = False):
        return _client.delete_rows(self.name, row_ids, sync)

    @property
    def meta(self):
        raise NotImplementedError("Phase 8 — Meta proto 未定稿")
