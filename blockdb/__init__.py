"""blockdb — data layer.

The whole public API is imported from the package root (`from blockdb import ...`).
Implementation modules are all underscore-prefixed (`_table` / `_block_table` / `_time_table` /
`_column` / `_operator` / `_query` / `_logical_type` / `_chain`) and are not exposed, so lowercase
module names do not show up next to the utility classes (`NormalTable` / `EventTable` / ...) in
autocompletion.

`blockdb.operator` is the one exception -- a public submodule, because the `filter` it exports
shadows the builtin and that has to be a choice the caller makes explicitly:

    from blockdb import C, NormalTable
    from blockdb.operator import filter, dedup       # ETL plans
    NormalTable("demo.records").filter(C.amount > 1)  # queries need no import
"""

from importlib.metadata import version as _pkg_version, PackageNotFoundError

try:
    __version__ = _pkg_version("blockdb-py")
except PackageNotFoundError:  # running from a source tree with no install (not built)
    __version__ = "0+unknown"

from blockdb._table import NormalTable
from blockdb._block_table import EventTable, StateTable, WorldStateReadyEvent, Subscribe
from blockdb._block_table import Readiness, Committed, RowsReady
from blockdb._time_table import TimeTable
from blockdb._column import C, Column
from blockdb._condition import IF_LARGER, IF_SMALLER
from blockdb._logical_type import LogicalType, restore_value
from blockdb._chain import get_chain, list_chains
from blockdb._removed import module_getattr as _module_getattr

__all__ = [
    "__version__",
    "NormalTable",
    "EventTable",
    "StateTable",
    "WorldStateReadyEvent",
    "Subscribe",
    "Readiness",
    "Committed",
    "RowsReady",
    "TimeTable",
    "C",
    "Column",
    "IF_SMALLER",
    "IF_LARGER",
    "LogicalType",
    "restore_value",
    "list_chains",
    "get_chain",
]

# Old names (Table, BlockTable, Aligned, ...) fail with a message naming their replacement.
__getattr__ = _module_getattr("blockdb")
