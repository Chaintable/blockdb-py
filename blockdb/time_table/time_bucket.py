"""time_at 时间桶对齐.

Time Table 的时间桶固定 60s，基于物理时间「向后取整、秒归零」产生：
  17:04:35 => 17:05:00
  17:04:00 => 17:04:00   # 秒恰为 0，已对齐，不进位

对齐在 SDK 侧做（读、写都对齐）：17:04:35 所属的时间桶就是向后取整的
17:05:00，因此读、写口径一致。
"""

import datetime as _dt

_OUT_FMT = "%Y-%m-%d %H:%M:00"
_IN_FMTS = (
    "%Y-%m-%d %H:%M:%S",
    "%Y-%m-%dT%H:%M:%S",
    "%Y-%m-%d %H:%M",
    "%Y-%m-%dT%H:%M",
)


def _parse(value) -> _dt.datetime:
    if isinstance(value, _dt.datetime):
        return value
    if not isinstance(value, str):
        raise TypeError(f"time_at must be str or datetime, got {type(value).__name__}")
    s = value.strip()
    for fmt in _IN_FMTS:
        try:
            return _dt.datetime.strptime(s, fmt)
        except ValueError:
            continue
    raise ValueError(f"unrecognized time_at format: {value!r}")


def align_time_at(value) -> str:
    """向后取整到整分钟、秒归零，输出 'YYYY-MM-DD HH:MM:00'。

    秒/微秒非 0 时进位到下一整分钟；恰为整分钟则原样。接受 str 或 datetime。
    """
    dt = _parse(value)
    dt = dt.replace(microsecond=0)
    if dt.second:
        dt = dt.replace(second=0) + _dt.timedelta(minutes=1)
    return dt.strftime(_OUT_FMT)
