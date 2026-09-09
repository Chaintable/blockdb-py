"""blockdb — data layer (v1 skeleton, Phase 0).

The whole public API is imported from the package root (`from blockdb import ...`).
Implementation modules are all underscore-prefixed (`_table` / `_block_table` / `_time_table` /
`_column` / `_operator` / `_logical_type`) and are not exposed, so lowercase module names do not
show up next to the utility classes (`NormalTable` / `EventTable` / ...) in autocompletion.
"""

from importlib.metadata import version as _pkg_version, PackageNotFoundError

try:
    __version__ = _pkg_version("blockdb-py")
except PackageNotFoundError:  # running from a source tree with no install (not built)
    __version__ = "0+unknown"

from blockdb._table import NormalTable
from blockdb._block_table import EventTable, StateTable, Block, Subscribe, Aligned
from blockdb._time_table import TimeTable
from blockdb._column import Column, filter
from blockdb._condition import IF_LARGER, IF_SMALLER
from blockdb._logical_type import LogicalType, restore_value
from blockdb._operator import Operator

__all__ = [
    "__version__",
    "NormalTable",
    "EventTable",
    "StateTable",
    "Block",
    "Subscribe",
    "Aligned",
    "TimeTable",
    "Column",
    "filter",
    "IF_SMALLER",
    "IF_LARGER",
    "LogicalType",
    "restore_value",
    "Operator",
]
