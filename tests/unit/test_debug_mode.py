"""BLOCKDB_DEBUG 模式单元测试。

覆盖：
- env var / set_debug 双开关读取顺序
- dispatcher 4 个写函数在 debug 下短路：写一行 JSON 到 FIFO，不落 mock store，返回占位 job_id
- JSON 行格式：operation / table_id / rows_count / rows_sample（前 10）
- datetime / bytes 序列化兜底
- TABLE_WRITE_FIFO_PATH 校验：未设置 / 不存在 / 不是 FIFO 都 RuntimeError
- 无 reader 时非阻塞、不抛
- 并发写不穿插
"""

import datetime as _dt
import json
import os
import queue
import stat
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from blockdb._grpc_client import debug as _debug
from blockdb._grpc_client.blockdb import (
    __init__ as dispatcher,  # noqa: F401  (确保模块被 import)
    table_mock,
)
from blockdb._grpc_client.blockdb import _debug_log


# ---------- 公共 fixture ----------

@pytest.fixture(autouse=True)
def _reset_debug_state(monkeypatch):
    """每个测试都从干净状态开始：清环境变量、清运行时覆写、清 mock store、关 FIFO fd。"""
    monkeypatch.delenv("BLOCKDB_DEBUG", raising=False)
    monkeypatch.delenv("BLOCKDB_CLIENT_MODE", raising=False)
    monkeypatch.delenv("TABLE_WRITE_FIFO_PATH", raising=False)
    _debug._runtime_debug = None
    _debug_log._reset_for_test()
    table_mock.reset()
    yield
    _debug._runtime_debug = None
    _debug_log._reset_for_test()
    table_mock.reset()


@pytest.fixture
def fifo_reader(tmp_path, monkeypatch):
    """起一条临时 FIFO + 后台 reader 线程，行级 JSON 推到 queue。yield (path, queue)。

    读端用 O_RDONLY | O_NONBLOCK 抢先打开，避免 SDK 端 O_NONBLOCK 写 open 撞 ENXIO。
    """
    path = tmp_path / "test.fifo"
    os.mkfifo(str(path))
    monkeypatch.setenv("TABLE_WRITE_FIFO_PATH", str(path))

    read_fd = os.open(str(path), os.O_RDONLY | os.O_NONBLOCK)
    q: "queue.Queue[str]" = queue.Queue()
    stop = threading.Event()

    def reader():
        buf = b""
        while not stop.is_set():
            try:
                chunk = os.read(read_fd, 4096)
            except BlockingIOError:
                time.sleep(0.005)
                continue
            except OSError:
                break
            if not chunk:
                time.sleep(0.005)
                continue
            buf += chunk
            while b"\n" in buf:
                line, buf = buf.split(b"\n", 1)
                q.put(line.decode("utf-8"))

    t = threading.Thread(target=reader, daemon=True)
    t.start()
    yield path, q
    stop.set()
    t.join(timeout=1)
    try:
        os.close(read_fd)
    except OSError:
        pass


def _pop_payload(q: "queue.Queue[str]", timeout: float = 2.0) -> dict:
    return json.loads(q.get(timeout=timeout))


# ---------- is_debug() 读取顺序 ----------

def test_is_debug_default_off():
    assert _debug.is_debug() is False


@pytest.mark.parametrize("val", ["1", "true", "True", "yes", "on", "TRUE"])
def test_is_debug_env_truthy(monkeypatch, val):
    monkeypatch.setenv("BLOCKDB_DEBUG", val)
    assert _debug.is_debug() is True


@pytest.mark.parametrize("val", ["0", "false", "no", "off", ""])
def test_is_debug_env_falsy(monkeypatch, val):
    monkeypatch.setenv("BLOCKDB_DEBUG", val)
    assert _debug.is_debug() is False


def test_set_debug_overrides_env(monkeypatch):
    monkeypatch.setenv("BLOCKDB_DEBUG", "1")
    _debug.set_debug(False)
    assert _debug.is_debug() is False
    _debug.set_debug(True)
    assert _debug.is_debug() is True


# ---------- dispatcher 短路 + JSON 行格式 ----------

def test_upsert_rows_debug_writes_fifo_and_skips_store(monkeypatch, fifo_reader):
    _path, q = fifo_reader
    monkeypatch.setenv("BLOCKDB_DEBUG", "1")
    monkeypatch.setenv("BLOCKDB_CLIENT_MODE", "mock")  # debug 应优先于 mock
    from blockdb import NormalTable

    ret = NormalTable("chaintable.event.eth").write(
        [{"id": i, "v": f"r{i}"} for i in range(15)]
    )
    payload = _pop_payload(q)

    assert ret is True
    assert payload["operation"] == "upsert_rows"
    assert payload["table_id"] == "chaintable.event.eth"
    assert payload["rows_count"] == 15
    assert len(payload["rows_sample"]) == 10
    assert payload["rows_sample"][0] == {"id": 0, "v": "r0"}
    # mock store 未被写
    assert table_mock._store == {}


def test_delete_rows_debug(monkeypatch, fifo_reader):
    _path, q = fifo_reader
    monkeypatch.setenv("BLOCKDB_DEBUG", "1")
    from blockdb import NormalTable

    ret = NormalTable("t").delete(["a", "b", "c"])
    payload = _pop_payload(q)

    assert ret is True
    assert payload == {
        "operation": "delete_rows",
        "table_id": "t",
        "rows_count": 3,
        "rows_sample": ["a", "b", "c"],
    }


def test_upsert_block_debug(monkeypatch, fifo_reader):
    _path, q = fifo_reader
    monkeypatch.setenv("BLOCKDB_DEBUG", "1")
    from blockdb import EventTable, WorldStateReadyEvent

    block = WorldStateReadyEvent(block_id="b1", block_height=10, block_timestamp=0)
    rows = [{"x": i} for i in range(3)]
    ret = EventTable("bt").write(rows, block.block_id)
    payload = _pop_payload(q)

    assert ret is True
    # spec：当前 dispatcher 调用没把 block 元信息传到 _debug_log，rows_sample 即 rows
    assert payload == {
        "operation": "upsert_block",
        "table_id": "bt",
        "rows_count": 3,
        "rows_sample": rows,
    }


def test_batch_upsert_block_bundle_debug(monkeypatch, fifo_reader):
    _path, q = fifo_reader
    monkeypatch.setenv("BLOCKDB_DEBUG", "1")
    from blockdb import EventTable

    rows = [{"x": i, "block_id": "0x" + "ab" * 32, "block_height": 6001 + i,
             "block_timestamp": "2026-01-01T00:00:00Z"} for i in range(3)]
    ret = EventTable("bt").batch_write(rows, 7)
    payload = _pop_payload(q)

    assert ret is True
    assert payload == {
        "operation": "batch_upsert_block_bundle",
        "table_id": "bt",
        "bundle": 7,
        "rows_count": 3,
        "rows_sample": rows,
    }


def test_upsert_time_rows_debug(monkeypatch, fifo_reader):
    _path, q = fifo_reader
    monkeypatch.setenv("BLOCKDB_DEBUG", "1")
    rows = [{"id": 1, "v": "a"}]
    ret = _debug_log.log_upsert_time_rows("tt", rows)
    payload = _pop_payload(q)

    assert ret == "debug-job"
    assert payload == {
        "operation": "upsert_time_rows",
        "table_id": "tt",
        "rows_count": 1,
        "rows_sample": rows,
    }


# ---------- 默认 / mock 路径不回归 ----------

def test_default_mock_path_still_writes(monkeypatch):
    """无 BLOCKDB_DEBUG 时 mock 模式正常落 store——确认 debug 短路没误伤。"""
    monkeypatch.setenv("BLOCKDB_CLIENT_MODE", "mock")
    from blockdb import NormalTable

    t = NormalTable("t")
    t.write([{"id": 1, "v": "a"}])
    assert t.get(1) == {"id": 1, "v": "a"}


# ---------- 日志格式 / 序列化兜底 ----------

def test_log_format_handles_datetime_and_bytes(fifo_reader):
    """datetime 转 RFC3339 字符串（naive 当 UTC，'+00:00' 写成 'Z'）、bytes 转 0xhex。"""
    _path, q = fifo_reader
    _debug_log.log_upsert_rows("t", [
        {"ts": _dt.datetime(2026, 5, 12, 0, 0, 0), "blob": b"\xde\xad"},
    ])
    payload = _pop_payload(q)
    row = payload["rows_sample"][0]
    assert row["ts"] == "2026-05-12T00:00:00Z"
    assert row["blob"] == "0xdead"


def test_log_format_keeps_aware_datetime_offset(fifo_reader):
    """带时区的 datetime 保留原偏移（仍是合法 RFC3339），只有 naive 才补 'Z'。

    注意这和 _time_str.to_naive_utc 的口径不同：那边会先归到 UTC。这里只是「这次写入会写什么」
    的预览，不参与真正的序列化（py_to_value 现在根本不收 datetime），所以不强求归一。
    """
    _path, q = fifo_reader
    tz = _dt.timezone(_dt.timedelta(hours=8))
    _debug_log.log_upsert_rows("t", [
        {"ts": _dt.datetime(2026, 5, 12, 8, 0, 0, tzinfo=tz)},
    ])
    payload = _pop_payload(q)
    assert payload["rows_sample"][0]["ts"] == "2026-05-12T08:00:00+08:00"


def test_log_empty_rows(fifo_reader):
    _path, q = fifo_reader
    ret = _debug_log.log_upsert_rows("t", [])
    payload = _pop_payload(q)
    assert ret == "debug-job"
    assert payload == {
        "operation": "upsert_rows",
        "table_id": "t",
        "rows_count": 0,
        "rows_sample": [],
    }


def test_rows_sample_caps_at_10(fifo_reader):
    _path, q = fifo_reader
    _debug_log.log_upsert_rows("t", [{"i": i} for i in range(100)])
    payload = _pop_payload(q)
    assert payload["rows_count"] == 100
    assert len(payload["rows_sample"]) == 10
    assert payload["rows_sample"][-1] == {"i": 9}


# ---------- TABLE_WRITE_FIFO_PATH 校验 ----------

def test_raise_when_fifo_path_unset(monkeypatch):
    monkeypatch.delenv("TABLE_WRITE_FIFO_PATH", raising=False)
    with pytest.raises(RuntimeError, match="TABLE_WRITE_FIFO_PATH"):
        _debug_log.log_upsert_rows("t", [{"id": 1}])


def test_raise_when_fifo_path_missing(monkeypatch, tmp_path):
    monkeypatch.setenv("TABLE_WRITE_FIFO_PATH", str(tmp_path / "nope"))
    with pytest.raises(RuntimeError, match="does not exist"):
        _debug_log.log_upsert_rows("t", [{"id": 1}])


def test_raise_when_path_is_regular_file(monkeypatch, tmp_path):
    p = tmp_path / "not_fifo.txt"
    p.write_text("hi")
    assert not stat.S_ISFIFO(os.stat(str(p)).st_mode)
    monkeypatch.setenv("TABLE_WRITE_FIFO_PATH", str(p))
    with pytest.raises(RuntimeError, match="is not a FIFO"):
        _debug_log.log_upsert_rows("t", [{"id": 1}])


# ---------- 无 reader：非阻塞 + 安静跳过 ----------

def test_no_reader_drops_silently(monkeypatch, tmp_path):
    """FIFO 存在但没人读，写应立即返回不抛。"""
    p = tmp_path / "no_reader.fifo"
    os.mkfifo(str(p))
    monkeypatch.setenv("TABLE_WRITE_FIFO_PATH", str(p))

    # 用一个粗略 timeout 保护：真 hang 的话 join 不会回来
    result = {}

    def call():
        result["ret"] = _debug_log.log_upsert_rows("t", [{"id": 1}])

    t = threading.Thread(target=call)
    t.start()
    t.join(timeout=1.5)
    assert not t.is_alive(), "log_upsert_rows hang 了（无 reader 时应非阻塞）"
    assert result["ret"] == "debug-job"


# ---------- 并发：行不穿插 ----------

def test_concurrent_writes_no_interleaving(fifo_reader):
    """本进程多线程写 FIFO，每行 JSON 都能完整 decode。"""
    _path, q = fifo_reader

    def writer(i):
        _debug_log.log_upsert_rows(f"t{i}", [{"id": i, "v": f"r{i}"}])

    threads = [threading.Thread(target=writer, args=(i,)) for i in range(50)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    seen = set()
    for _ in range(50):
        payload = _pop_payload(q, timeout=3.0)
        assert payload["operation"] == "upsert_rows"
        assert payload["rows_count"] == 1
        seen.add(payload["table_id"])
    assert seen == {f"t{i}" for i in range(50)}
