"""Public operator pipeline API — `filter` / `deduplicate` / `Operator`.

实现在私有模块 `_operator`。这里保留一个**公共** `blockdb.operator` 入口，专门
为文档与用户代码里的 `from blockdb.operator import filter as op_filter` 这种写法
提供稳定路径——这两个返回 `Operator` 的便捷函数与包根的 `blockdb.filter`
（`_column.filter`，返回 condition JSON 字符串）同名但不同义，无法在包根同时导出，
故仍从 `blockdb.operator` 子模块按需导入。

    from blockdb import Column
    from blockdb.operator import filter as op_filter, deduplicate as op_dedup

    op = op_filter((Column("value") > 0)).deduplicate(Column("tx_id"))
    op.to_dict()   # → {"relations": [...]}
"""

from blockdb._operator import Operator, filter, deduplicate

__all__ = ["Operator", "filter", "deduplicate"]
