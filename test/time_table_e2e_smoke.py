"""TimeTable e2e smoke: create -> save -> upsert -> get_value -> drop.

直接打 dev k8s 集群（默认 BLOCKDB_CLIENT_MODE=real），跑一次完整闭环并断言
向后取整、跨桶 `<= time_at desc limit 1` 等关键语义。运行前确保能访问
`blockdb-time-{read,write}-dev-*.elb` 和 L2 meta ELB。

用法：
    python test/time_table_e2e_smoke.py

测试表：`manual.time_smoke_yzc_20260526`（脚本结束 always drop）。
"""

import datetime as dt
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

os.environ.pop("BLOCKDB_HOST", None)  # 强制走 k8s ELB
os.environ.setdefault("BLOCKDB_CLIENT_MODE", "real")

from blockdb import TimeTable  # noqa: E402
from blockdb._grpc_client import blockdb as c  # noqa: E402


TABLE = "manual.time_smoke_yzc_20260526"
UTC = dt.timezone.utc


def _bucket(y, mo, d, h, mi):
    return dt.datetime(y, mo, d, h, mi, 0, tzinfo=UTC)


def _expect(actual, expected, label):
    ok = actual == expected
    mark = "PASS" if ok else "FAIL"
    print(f"  [{mark}] {label}: actual={actual!r}")
    if not ok:
        raise AssertionError(f"{label}: expected {expected!r}, got {actual!r}")


def main():
    t = TimeTable(TABLE)

    print("--- clean any leftover ---")
    try:
        c.drop_time_table(TABLE)
        print("  prev table dropped")
    except Exception as e:
        print("  no leftover:", type(e).__name__)

    print("--- create + save id_type=STRING ---")
    c.create_time_table(TABLE)
    c.save_time_table(TABLE, id_type="STRING")

    print("--- meta ---")
    meta = t.meta
    col_names = sorted(col["name"] for col in meta["time_columns"])
    _expect(col_names, ["id", "time_at", "value"], "meta columns")
    _expect(
        sorted(meta["derived_tables"]),
        sorted([TABLE, TABLE + "._archive"]),
        "derived tables",
    )

    print("--- upsert @ 12:04:35 (ceiling -> 12:05:00) ---")
    try:
        job = t.upsert_time_rows(
            "2026-05-26 12:04:35",
            [{"id": "alpha", "value": 1.23}, {"id": "beta", "value": 4.56}],
            sync=True,
        )
        print("  job_id:", job)
    finally:
        pass

    b1205 = _bucket(2026, 5, 26, 12, 5)
    b1301 = _bucket(2026, 5, 26, 13, 1)

    print("--- read assertions: ceiling alignment ---")
    _expect(
        t.get_value("alpha", "2026-05-26 12:05:00"),
        {"id": "alpha", "value": 1.23, "time_at": b1205},
        "exact bucket 12:05:00",
    )
    _expect(
        t.get_value("alpha", "2026-05-26 12:04:35"),
        {"id": "alpha", "value": 1.23, "time_at": b1205},
        "12:04:35 ceiling -> 12:05:00",
    )
    _expect(
        t.get_value("alpha", "2026-05-26 12:05:59"),
        {"id": "alpha", "value": 1.23, "time_at": b1205},
        "12:05:59 ceiling -> 12:06:00 (<= finds 12:05:00)",
    )
    _expect(
        t.get_value("alpha", "2026-05-26 12:04:00"),
        None,
        "12:04:00 already aligned -> no point at or before",
    )
    _expect(
        t.get_value("alpha", "2026-05-26 12:03:59"),
        None,
        "12:03:59 ceiling -> 12:04:00 -> still None",
    )

    print("--- batch row 'beta' ---")
    _expect(
        t.get_value("beta", "2026-05-26 12:05:00"),
        {"id": "beta", "value": 4.56, "time_at": b1205},
        "batch row beta",
    )

    print("--- write 2nd bucket 13:00:30 -> 13:01:00 ---")
    t.upsert_time_rows("2026-05-26 13:00:30", [{"id": "alpha", "value": 9.99}], sync=True)
    _expect(
        t.get_value("alpha", "2026-05-26 13:01:00"),
        {"id": "alpha", "value": 9.99, "time_at": b1301},
        "latest bucket 13:01:00",
    )
    _expect(
        t.get_value("alpha", "2026-05-26 12:30:00"),
        {"id": "alpha", "value": 1.23, "time_at": b1205},
        "between buckets -> archive `<= time_at desc limit 1`",
    )

    print("\nALL PASS ✓")


if __name__ == "__main__":
    try:
        main()
    finally:
        print("--- cleanup: drop_time_table ---")
        try:
            c.drop_time_table(TABLE)
            print("  dropped")
        except Exception as e:
            print("  drop ERR:", type(e).__name__, str(e)[:200])
