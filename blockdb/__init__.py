"""blockdb — 数据层（v1 骨架，Phase 0）.

公共 API 全部从包根导入（`from blockdb import ...`）。实现模块一律以下划线开头
（`_table` / `_block_table` / `_time_table` / `_column` / `_operator` / `_logical_type`），
不对外暴露，避免小写模块名和工具类（`Table` / `TimeTable` / ...）在自动补全里并列干扰。
"""

from importlib.metadata import version as _pkg_version, PackageNotFoundError

try:
    __version__ = _pkg_version("blockdb-py")
except PackageNotFoundError:  # 源码树里没装时（未 build）
    __version__ = "0+unknown"

from blockdb._table import Table
from blockdb._block_table import BlockTable, Block, Subscribe, Aligned
from blockdb._time_table import TimeTable, align_time_at
from blockdb._column import Column, filter
from blockdb._logical_type import LogicalType, restore_value
from blockdb._operator import Operator

__all__ = [
    "__version__",
    "Table",
    "BlockTable",
    "Block",
    "Subscribe",
    "Aligned",
    "TimeTable",
    "align_time_at",
    "Column",
    "filter",
    "LogicalType",
    "restore_value",
    "Operator",
]
