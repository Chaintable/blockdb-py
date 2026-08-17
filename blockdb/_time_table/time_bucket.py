"""time_at 时间桶对齐.

Time Table 的时间桶固定 60s，基于物理时间「向后取整、秒归零」产生：
  17:04:35 => 17:05:00
  17:04:00 => 17:04:00   # 秒恰为 0，已对齐，不进位

对齐在 SDK 侧做（读、写都对齐）：17:04:35 所属的时间桶就是向后取整的
17:05:00，因此读、写口径一致。

时间一律 UTC、一律 RFC3339 字符串（与 TIMESTAMP 列读回来的形态一致）：
输入不带时区的按 UTC 理解，带时区的先折算成 UTC；输出恒为 '...Z'。
"""

import datetime as _dt

_OUT_FMT = "%Y-%m-%dT%H:%M:00Z"
# 带时区的形式（RFC3339，'Z' 或 '+08:00'）必须收：TIMESTAMP 列读回来就是这个，
# 用户拿 get_value 的 time_at 再喂回 align_time_at 是常规用法。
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


def _to_naive_utc(dt: _dt.datetime) -> _dt.datetime:
    """带时区的一律折算成 UTC 再去掉 tzinfo；naive 的原样当 UTC 用。"""
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(_dt.timezone.utc).replace(tzinfo=None)


def _parse(value) -> _dt.datetime:
    if isinstance(value, _dt.datetime):
        return _to_naive_utc(value)
    if not isinstance(value, str):
        raise TypeError(f"time_at must be str or datetime, got {type(value).__name__}")
    s = value.strip()
    for fmt in _IN_FMTS:
        try:
            return _to_naive_utc(_dt.datetime.strptime(s, fmt))
        except ValueError:
            continue
    raise ValueError(f"unrecognized time_at format: {value!r}")


def align_time_at(value) -> str:
    """向后取整到整分钟、秒归零，输出 RFC3339 'YYYY-MM-DDTHH:MM:00Z'。

    秒/微秒非 0 时进位到下一整分钟；恰为整分钟则原样。接受 str（含 RFC3339，
    如 '2026-08-16T22:43:00Z'）或 datetime；带时区的按 UTC 折算。
    """
    dt = _parse(value)
    if dt.second or dt.microsecond:
        dt = dt.replace(second=0, microsecond=0) + _dt.timedelta(minutes=1)
    return dt.strftime(_OUT_FMT)
