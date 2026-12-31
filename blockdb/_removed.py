"""Point removed names at their replacements.

Code and examples written for older blockdb-py releases still circulate, and a bare "cannot
import name" or "has no attribute" leaves the reader -- or the AI assistant writing the code --
guessing. These tables turn that failure into one that names the current API. Nothing here
brings an old name back: it still fails, only with a better message.
"""

import dis
import sys

DOCS = "https://docs.chaintable.com/reference/sdk/blockdb-py"

_IMPORT_FROM = dis.opmap["IMPORT_FROM"]


class RemovedNameError(ImportError):
    """`from blockdb import <removed name>`; the message names the replacement."""


class RemovedAttributeError(AttributeError):
    """`blockdb.<removed name>` or `table.<removed method>`; the message names the replacement."""


REMOVED_NAMES = {
    "blockdb": {
        "Table": "NormalTable",
        "BlockTable": "EventTable for an event table, StateTable for a state table",
        "Block": "the block_id string: EventTable(table_id, block_id) to read, table.write(rows, block_id) to "
                 "write; Subscribe yields WorldStateReadyEvent",
        "Aligned": "Subscribe(tables=..., requires=...), which aligns heights itself",
        "filter": "`from blockdb.operator import filter`",
        "Operator": "`from blockdb.operator import filter, dedup`",
        "align_time_at": "nothing: TimeTable.write takes any time_at and the server buckets it",
    },
}

_NO_CANCEL = "nothing: there is no replacement for cancelling a batch_write job"

NORMAL_TABLE_METHODS = {
    "get_row": "get(row_id)",
    "batch_get_rows": "get_many(row_ids)",
    "filter_rows": "filter(C.<column> == value).query() or find('<SQL condition>')",
    "upsert_rows": "write(rows)",
    "batch_upsert_rows": "batch_write(rows)",
    "delete_rows": "delete(row_ids)",
    "cancel_batch_write_job": _NO_CANCEL,
}

BLOCK_TABLE_METHODS = {
    # The block these took as an argument now goes to the constructor; dropping it reads the latest.
    "get_event": "EventTable(table_id, block_id).get(event_id): pass the block to the constructor",
    "get_state": "StateTable(table_id, block_id).get(state_id): pass the block to the constructor, "
                 "or get() reads the latest state",
    "upsert_block": "write(rows, block_id)",
    "upsert_block_bundle": "batch_write(rows, bundle_id)",
    "batch_upsert_block_bundle": "batch_write(rows, bundle_id)",
    "cancel_batch_write_job": _NO_CANCEL,
}

TIME_TABLE_METHODS = {
    "get_value": "TimeTable(table_id, time_at).get(row_id): pass the time to the constructor, "
                 "or get() reads the latest value",
    "upsert_time_rows": "write(rows, time_at)",
    "batch_upsert_time_rows": "batch_write(rows)",
    "cancel_batch_write_job": _NO_CANCEL,
}


def _importing(frame):
    """Whether the frame is executing `from <module> import <name>`.

    `from m import x` only reports the AttributeError of a module __getattr__ as a generic
    "cannot import name", so the hint has to be an ImportError there. Everywhere else it must stay
    an AttributeError, or hasattr() and getattr(m, x, default) would raise instead of answering.
    """
    try:
        return frame.f_code.co_code[frame.f_lasti] == _IMPORT_FROM
    except Exception:  # any interpreter that does not expose this falls back to AttributeError
        return False


def module_getattr(module):
    """A PEP 562 module __getattr__ that explains the module's removed names."""
    names = REMOVED_NAMES[module]

    def __getattr__(name):
        hint = names.get(name)
        if hint is None:
            raise AttributeError(f"module {module!r} has no attribute {name!r}")
        message = f"{module}.{name} was removed; use {hint}. See {DOCS}"
        if _importing(sys._getframe(1)):
            raise RemovedNameError(message, name=name)
        raise RemovedAttributeError(message)

    return __getattr__


class RemovedMethodHints:
    """Mixin: a removed method name fails with its replacement instead of a bare AttributeError.

    __getattr__ only runs after normal lookup fails, so no live attribute is affected.
    """

    _removed_methods = {}

    def __getattr__(self, name):
        hint = type(self)._removed_methods.get(name)
        if hint is None:
            raise AttributeError(f"{type(self).__name__!r} object has no attribute {name!r}")
        raise RemovedAttributeError(f"{type(self).__name__}.{name}() was removed; use {hint}. See {DOCS}")
