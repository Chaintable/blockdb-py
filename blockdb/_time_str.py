"""SDK 认哪些时间写法——全仓唯一的一份。

用户直面的时间一律是字符串（TIMESTAMP 列读回来就是 RFC3339），但 SDK 各处需要的
内部形态不同：时间桶对齐要 datetime，订阅游标要 epoch 秒。所以解析逻辑集中在这里，
各处只做自己那步转换，避免"这个接口认 RFC3339、那个不认"的口径分裂。

时间一律按 UTC：不带时区的字符串/datetime 当 UTC，带时区的先折算成 UTC。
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
    """带时区的一律折算成 UTC 再去掉 tzinfo；naive 的原样当 UTC 用。"""
    if dt.tzinfo is None:
        return dt
    return dt.astimezone(_dt.timezone.utc).replace(tzinfo=None)


def parse_time(value, field: str = "time_at") -> _dt.datetime:
    """时间字符串 / datetime → naive UTC datetime。

    接受 `YYYY-MM-DD HH:MM[:SS[.ffffff]]`、带 `T` 分隔的同款，以及 RFC3339
    （`...Z` / `+08:00`）。`field` 只用来让报错指出是哪个参数。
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


def to_epoch(value, field: str = "start_at"):
    """时间 → Unix epoch 秒（int）。`None` 原样返回；已经是数字的原样取整。

    给 wire 上仍是 int64 秒的字段用（如订阅游标 `start_timestamp`）。
    """
    if value is None:
        return None
    if isinstance(value, bool):   # bool 是 int 的子类，挡在数字分支前面
        raise TypeError(f"{field} must be str, datetime or int, got bool")
    if isinstance(value, (int, float)):
        return int(value)
    dt = parse_time(value, field)
    return int(dt.replace(tzinfo=_dt.timezone.utc).timestamp())
