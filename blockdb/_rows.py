"""Row-shape checks shared by the batch write paths."""


def require_uniform_columns(rows):
    """Materialise rows and require every one of them to carry the same columns.

    A bulk write has no per-row column list on the wire: the server reads the columns to update off
    the **first** row and rejects any later row whose columns differ. Checking it here too turns
    that into an error at the call site, before an upload and an asynchronous import that would
    only fail afterwards.

    Returns the rows as a list, since a generator could not be inspected and then written.
    """
    rows = list(rows)
    if not rows:
        return rows

    expected = None
    for index, row in enumerate(rows):
        if not isinstance(row, dict):
            raise TypeError(f"row {index} must be a dict, got {type(row).__name__}")
        columns = frozenset(row)
        if expected is None:
            expected = columns
            continue
        if columns != expected:
            missing = sorted(expected - columns)
            extra = sorted(columns - expected)
            raise ValueError(
                f"row {index} does not carry the same columns as row 0 "
                f"(missing {missing}, extra {extra}); every row of one batch write must have the "
                "same columns, because the server takes the column list from the first row"
            )
    return rows
