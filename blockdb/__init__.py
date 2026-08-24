"""blockdb — data layer (v1 skeleton, Phase 0).

The whole public API is imported from the package root (`from blockdb import ...`).
Implementation modules are all underscore-prefixed (`_table` / `_block_table` / `_time_table` /
`_column` / `_operator` / `_logical_type`) and are not exposed, so lowercase module names do not
show up next to the utility classes (`Table` / `TimeTable` / ...) in autocompletion.
"""

from importlib.metadata import version as _pkg_version, PackageNotFoundError

try:
    __version__ = _pkg_version("blockdb-py")
except PackageNotFoundError:  # running from a source tree with no install (not built)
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
