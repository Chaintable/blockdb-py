"""Public operator API — `filter` / `dedup`.

    from blockdb import C
    from blockdb.operator import filter, dedup

    op = filter(C.value > 0).dedup("tx_id")

Both return a plan and both start a chain, so there is no class to import or construct. They live
in this submodule rather than at the package root because `filter` shadows the builtin: importing
it is a choice the caller makes for one module, not something `from blockdb import *` does behind
their back. `table.filter()` is the query-side counterpart and needs no import at all.
"""

from blockdb._operator import filter, dedup

__all__ = ["filter", "dedup"]
