"""blockdb — 数据层（v1 骨架，Phase 0）."""

from importlib.metadata import version as _pkg_version, PackageNotFoundError

try:
    __version__ = _pkg_version("blockdb-py")
except PackageNotFoundError:  # 源码树里没装时（未 build）
    __version__ = "0+unknown"

from blockdb.table import Table
from blockdb.block_table import BlockTable, Block, Aligned
from blockdb.time_table import TimeTable
from blockdb.column import Column, filter
from blockdb.logical_type import LogicalType
from blockdb import operator
from blockdb.operator import Operator

__all__ = [
    "__version__",
    "Table",
    "BlockTable",
    "Block",
    "Aligned",
    "TimeTable",
    "Column",
    "filter",
    "LogicalType",
    "operator",
    "Operator",
]
