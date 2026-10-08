"""_time_str 单测：SDK 接受哪些时间写法、各自转成什么。纯函数，不碰网络。

取代早先的 test_time_bucket.py：`align_time_at`（SDK 侧向后取整到分钟桶）已经在
「时间表 SDK 侧一律不取整」那次重构里删掉了，桶完全由服务端定。现在时间处理只剩这个模块，
它只做「解析 + 格式转换」，**不做任何取整**。
"""

import datetime as dt
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import pytest  # noqa: E402

from blockdb._time_str import parse_time, to_epoch, to_naive_utc, to_rfc3339  # noqa: E402


# ---------- 接受的写法 ----------

@pytest.mark.parametrize("value", [
    "2026-05-18 17:04:35",
    "2026-05-18T17:04:35",
    "2026-05-18 17:04:35Z",
    "2026-05-18T17:04:35+00:00",
])
def test_parse_accepts_spellings(value):
    assert parse_time(value) == dt.datetime(2026, 5, 18, 17, 4, 35)


def test_parse_without_seconds():
    assert parse_time("2026-05-18 17:04") == dt.datetime(2026, 5, 18, 17, 4, 0)


def test_parse_keeps_microseconds():
    assert parse_time("2026-05-18 17:04:35.123456") == \
        dt.datetime(2026, 5, 18, 17, 4, 35, 123456)


def test_parse_datetime_passthrough():
    value = dt.datetime(2026, 5, 18, 17, 4, 35)
    assert parse_time(value) == value


def test_bad_format_raises():
    with pytest.raises(ValueError):
        parse_time("18/05/2026 17:04")


def test_bad_type_raises():
    with pytest.raises(TypeError):
        parse_time(1747584000)


def test_error_message_names_the_field():
    with pytest.raises(ValueError, match="start_at"):
        parse_time("18/05/2026", "start_at")


# ---------- 时区一律归到 UTC ----------

def test_aware_input_converted_to_utc():
    tz = dt.timezone(dt.timedelta(hours=8))
    assert parse_time(dt.datetime(2026, 5, 18, 17, 4, 35, tzinfo=tz)) == \
        dt.datetime(2026, 5, 18, 9, 4, 35)


def test_offset_string_converted_to_utc():
    assert parse_time("2026-05-18T17:04:35+08:00") == dt.datetime(2026, 5, 18, 9, 4, 35)


def test_naive_is_treated_as_utc():
    value = dt.datetime(2026, 5, 18, 17, 4, 35)
    assert to_naive_utc(value) == value


# ---------- to_rfc3339：只转格式，不取整 ----------

def test_rfc3339_does_not_round_to_a_bucket():
    # 早先的 align_time_at 会把这个进位到 17:05:00；现在原样保留，桶由服务端定
    assert to_rfc3339("2026-05-18 17:04:35") == "2026-05-18T17:04:35Z"


def test_rfc3339_keeps_subsecond():
    assert to_rfc3339("2026-05-18 17:04:35.123456") == "2026-05-18T17:04:35.123456Z"


def test_rfc3339_drops_zero_microseconds():
    assert to_rfc3339(dt.datetime(2026, 5, 18, 17, 4, 0)) == "2026-05-18T17:04:00Z"


def test_rfc3339_normalises_offset_to_z():
    assert to_rfc3339("2026-05-18T17:04:35+08:00") == "2026-05-18T09:04:35Z"


# ---------- to_epoch：订阅游标那类还是 int 秒的字段 ----------

def test_epoch_from_string():
    assert to_epoch("2026-05-18 17:04:35") == 1779123875  # UTC


def test_epoch_none_passes_through():
    assert to_epoch(None) is None


def test_epoch_number_truncated():
    assert to_epoch(1747584000.9) == 1747584000


def test_epoch_rejects_bool():
    # bool 是 int 的子类，必须在数值分支之前挡掉
    with pytest.raises(TypeError, match="bool"):
        to_epoch(True)
