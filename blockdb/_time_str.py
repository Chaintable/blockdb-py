"""The time spellings the SDK accepts -- the single source for the whole repo.

Users always deal with time as strings (a TIMESTAMP column reads back as RFC3339), but the SDK
needs different internal shapes: time table endpoints want an RFC3339 string, subscription
cursors need epoch seconds. So parsing lives here and each caller only does its own conversion
step, avoiding the "this endpoint accepts RFC3339, that one does not" split.

Time is always UTC: strings/datetimes without a timezone are treated as UTC, and ones with a
timezone are converted to UTC first.
"""

import datetime as _dt
import functools as _functools
import re as _re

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


# The spellings above, matched in one go. strptime is slow (~10us a call), and trying _IN_FMTS in
# order costs six of them for the common RFC3339 `...Z` form; a batch write parses one time_at per
# row, so on 100k rows that alone was most of the call. Anything this does not match falls back to
# the strptime loop, which stays the definition of what is accepted.
_FAST_RE = _re.compile(
    r"(\d{4})-(\d{2})-(\d{2})[T ](\d{2}):(\d{2})"
    r"(?::(\d{2})(?:\.(\d{1,6}))?(Z|[+-]\d{2}:?\d{2})?)?"
)


def _fast_parse(s: str):
    """The common spellings -> naive UTC datetime, or None to let the strptime loop decide."""
    m = _FAST_RE.fullmatch(s)
    if m is None:
        return None
    year, month, day, hour, minute, second, frac, tz = m.groups()
    try:
        dt = _dt.datetime(
            int(year), int(month), int(day), int(hour), int(minute),
            int(second) if second else 0,
            int(frac.ljust(6, "0")) if frac else 0,
        )
    except ValueError:
        return None
    if tz and tz != "Z":
        offset = _dt.timedelta(hours=int(tz[1:3]), minutes=int(tz[-2:]))
        dt = dt - offset if tz[0] == "+" else dt + offset
    return dt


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
    dt = _fast_parse(s)
    if dt is not None:
        return dt
    for fmt in _IN_FMTS:
        try:
            return to_naive_utc(_dt.datetime.strptime(s, fmt))
        except ValueError:
            continue
    raise ValueError(
        f"unrecognized {field} format: {value!r}; expected 'YYYY-MM-DD HH:MM[:SS[.ffffff]]' (a 'T' "
        f"in place of the space works too), optionally ending in 'Z' or an offset such as "
        f"'+08:00', e.g. '2026-10-09T07:00:00Z'")


def to_rfc3339(value, field: str = "time_at") -> str:
    """Time string / datetime -> RFC3339 'YYYY-MM-DDTHH:MM:SSZ' (sub-second precision kept).

    A pure format conversion: the value is never rounded to a time bucket. Time tables take the
    point as given and the server decides which bucket it falls into.
    """
    if isinstance(value, str):
        # A batch usually repeats the same few instants (often one for every row), so strings are
        # cached; a bad one raises and is not cached, so its error still names the right field.
        return _str_to_rfc3339(value, field)
    return _format_rfc3339(parse_time(value, field))


@_functools.lru_cache(maxsize=4096)
def _str_to_rfc3339(value: str, field: str) -> str:
    return _format_rfc3339(parse_time(value, field))


def _format_rfc3339(dt: _dt.datetime) -> str:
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
