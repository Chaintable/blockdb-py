"""The time spellings the SDK accepts -- the single source for the whole repo.

Users always deal with time as strings (a TIMESTAMP column reads back as RFC3339), but the SDK
needs different internal shapes: time table endpoints want an RFC3339 string, subscription
cursors need epoch seconds. So parsing lives here and each caller only does its own conversion
step, avoiding the "this endpoint accepts RFC3339, that one does not" split.

Time is always UTC: strings/datetimes without a timezone are treated as UTC, and ones with a
timezone are converted to UTC first.
"""

import datetime as _dt

_IN_FMTS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%dT%H:%M",
    "%Y-%m-%d %H:%M:%S%z",
    "%Y-%m-%dT%H:%M:%S%z",
    "%Y-%m-%d %H:%M:%S.%f",
    "%Y-%m-%dT%H:%M:%S.%f",
    "%Y-%m-%d %H:%M:%S.%f%z",
    "%Y-%m-%dT%H:%M:%S.%f%z",
)


def to_naive_utc(dt: _dt.datetime) -> _dt.datetime:
    """Convert anything timezone-aware to UTC and drop tzinfo; naive values are used as UTC."""
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(_dt.timezone.utc).replace(tzinfo=None)


def parse_time(value, field: str = "time_at") -> _dt.datetime:
    """Time string / datetime -> naive UTC datetime.

    Accepts `YYYY-MM-DD HH:MM[:SS[.ffffff]]`, the same with a `T` separator, and RFC3339
    (`...Z` / `+08:00`). `field` is only used so errors can name the offending argument.
    """
    if isinstance(value, _dt.datetime):
        return to_naive_utc(value)
    if not isinstance(value, str):
        raise TypeError(
            f"{field} must be str or datetime, got {type(value).__name__}"
        )
    s = value.strip()
    for fmt in _IN_FMTS:
        try:
            return to_naive_utc(_dt.datetime.strptime(s, fmt))
        except ValueError:
            continue
    raise ValueError(f"unrecognized {field} format: {value!r}")


def to_rfc3339(value, field: str = "time_at") -> str:
    """Time string / datetime -> RFC3339 'YYYY-MM-DDTHH:MM:SSZ' (sub-second precision kept).

    A pure format conversion: the value is never rounded to a time bucket. Time tables take the
    point as given and the server decides which bucket it falls into.
    """
    dt = parse_time(value, field)
    if dt.microsecond:
        return dt.strftime("%Y-%m-%dT%H:%M:%S.%fZ")
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def to_epoch(value, field: str = "start_at"):
    """Time -> Unix epoch seconds (int). `None` passes through; numbers are just truncated.

    For the fields that are still int64 seconds on the wire (e.g. the subscription cursor
    `start_timestamp`).
    """
    if value is None:
        return None
    if isinstance(value, bool):   # bool subclasses int, so check it before the numeric branch
        raise TypeError(f"{field} must be str, datetime or int, got bool")
    if isinstance(value, (int, float)):
        return int(value)
    dt = parse_time(value, field)
    return int(dt.replace(tzinfo=_dt.timezone.utc).timestamp())
