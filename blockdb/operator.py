"""Public operator pipeline API — `filter` / `deduplicate` / `Operator`.

The implementation lives in the private module `_operator`. This **public** `blockdb.operator`
entry point exists to give docs and user code a stable path for
`from blockdb.operator import filter as op_filter`: these two convenience functions return an
`Operator` and share their name with `blockdb.filter` at the package root (`_column.filter`,
which returns a condition JSON string) while meaning something different, so they cannot both be
exported from the package root and are imported from the `blockdb.operator` submodule instead.

    from blockdb import Column
    from blockdb.operator import filter as op_filter, deduplicate as op_dedup

    op = op_filter((Column("value") > 0)).deduplicate(Column("tx_id"))
    op.to_dict()   # -> {"relations": [...]}
"""

from blockdb._operator import Operator, filter, deduplicate

__all__ = ["Operator", "filter", "deduplicate"]
