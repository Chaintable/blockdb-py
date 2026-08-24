"""time_at time bucket alignment.

A Time Table's buckets are fixed at 60s and derived from physical time by rounding up and
zeroing the seconds:
  17:04:35 => 17:05:00
  17:04:00 => 17:04:00   # already aligned (seconds are 0), no carry

Alignment happens SDK-side (on both reads and writes): the bucket 17:04:35 belongs to is the
rounded-up 17:05:00, so reads and writes agree.

Time is always UTC and always an RFC3339 string (the same shape a TIMESTAMP column reads back
as): input without a timezone is understood as UTC, input with one is converted to UTC, and
output is always '...Z'. The accepted input spellings live in `blockdb._time_str` (shared by the
whole repo).
"""

import datetime as _dt

from blockdb._time_str import parse_time as _parse

_OUT_FMT = "%Y-%m-%dT%H:%M:00Z"


def align_time_at(value) -> str:
    """Round up to a whole minute with zeroed seconds, returning RFC3339
    'YYYY-MM-DDTHH:MM:00Z'.

    Non-zero seconds/microseconds carry into the next whole minute; an exact minute is left alone.
    Accepts a str (including RFC3339 such as '2026-08-16T22:43:00Z') or a datetime; anything with
    a timezone is converted to UTC.
    """
    dt = _parse(value)
    if dt.second or dt.microsecond:
        dt = dt.replace(second=0, microsecond=0) + _dt.timedelta(minutes=1)
    return dt.strftime(_OUT_FMT)
