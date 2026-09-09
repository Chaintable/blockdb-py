"""Conditional-write modes.

A conditional write is spelled `condition=("balance", IF_LARGER)`. The mode is a constant rather
than a string the caller types out, so a typo is a NameError at import time instead of a rejected
request -- and so autocompletion can offer the two that exist.
"""

# Only update the stored row when the new value in the condition column is smaller / larger than
# the stored one. A row that does not exist yet is inserted either way.
IF_SMALLER = "if_smaller"
IF_LARGER = "if_larger"

_MODES = (IF_SMALLER, IF_LARGER)


def normalize_condition(condition):
    """Validate a condition and hand it on unchanged, or None.

    Checking the mode here keeps the error at the call site: the server answers a bad mode with a
    generic invalid-argument, which is a long way from the line that wrote it.
    """
    if condition is None:
        return None
    if not isinstance(condition, (tuple, list)) or len(condition) != 2:
        raise TypeError(
            f"condition must be (column, IF_SMALLER | IF_LARGER), got {condition!r}"
        )
    column, mode = condition
    if not column:
        raise ValueError("condition needs a column name")
    if column == "id":
        raise ValueError("condition cannot be on the primary key 'id'")
    if mode not in _MODES:
        raise ValueError(
            f"condition mode {mode!r} is not one of blockdb.IF_SMALLER / blockdb.IF_LARGER"
        )
    return (column, mode)
