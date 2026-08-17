"""time_at 时间桶对齐.

Time Table 的时间桶固定 60s，基于物理时间「向后取整、秒归零」产生：
  17:04:35 => 17:05:00
  17:04:00 => 17:04:00   # 秒恰为 0，已对齐，不进位

对齐在 SDK 侧做（读、写都对齐）：17:04:35 所属的时间桶就是向后取整的
17:05:00，因此读、写口径一致。

时间一律 UTC、一律 RFC3339 字符串（与 TIMESTAMP 列读回来的形态一致）：
输入不带时区的按 UTC 理解，带时区的先折算成 UTC；输出恒为 '...Z'。
认哪些输入写法见 `blockdb._time_str`（全仓共用一份）。
"""

import datetime as _dt

from blockdb._time_str import parse_time as _parse

_OUT_FMT = "%Y-%m-%dT%H:%M:00Z"


def align_time_at(value) -> str:
    """向后取整到整分钟、秒归零，输出 RFC3339 'YYYY-MM-DDTHH:MM:00Z'。

    秒/微秒非 0 时进位到下一整分钟；恰为整分钟则原样。接受 str（含 RFC3339，
    如 '2026-08-16T22:43:00Z'）或 datetime；带时区的按 UTC 折算。
    """
    dt = _parse(value)
    if dt.second or dt.microsecond:
        dt = dt.replace(second=0, microsecond=0) + _dt.timedelta(minutes=1)
    return dt.strftime(_OUT_FMT)
