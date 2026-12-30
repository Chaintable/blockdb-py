"""The reconnect cursor against the server's one-hour replay window.

Seen in prod: a consumer about 50 minutes behind lost its stream, and the reconnect clamped its
cursor to 30 minutes, skipping 103 blocks the server would still have replayed -- while the log said
the server replays the outage. The clamp now stays just inside the hour, and whatever it does skip
is logged with its time range.
"""

import time

import blockdb._block_table.subscribe as m
from blockdb import Subscribe
from blockdb._grpc_client.blockdb.events import KIND_COMMITTED

SERVER_REPLAY_S = 3600   # the server's subscribe.max_lookback


class _WireBlock:
    def __init__(self, height):
        self.id = f"0x{height:064x}"
        self.height = height
        self.timestamp = ""


class _Ev:
    def __init__(self, height, created_at):
        self.table_id = "t"
        self.block = _WireBlock(height)
        self.created_at = created_at
        self.kind = KIND_COMMITTED


class _Connections:
    """Each subscribe_l2 call plays the next scripted connection: its events, then the stream breaks."""

    def __init__(self, *connections):
        self.connections = list(connections)
        self.starts = []

    def subscribe_l2(self, tables, start_at=None, on_call=None, lookback=None):
        self.starts.append(start_at)
        yield from (self.connections.pop(0) if self.connections else [])
        raise ConnectionError("stream broke")


def _run(monkeypatch, *connections, events):
    """Listen until `events` events have arrived; return the start_at each connection sent."""
    fake = _Connections(*connections)
    monkeypatch.setattr(m, "_client", fake)
    monkeypatch.setattr(m, "RECONNECT_MIN_S", 0)
    sub = Subscribe(tables="t")
    got = 0
    for _ in sub.listen_events():
        got += 1
        if got >= events:
            sub.close()
            break
    return fake.starts


def _at(ts):
    return time.strftime("%Y-%m-%d %H:%M:%S UTC", time.gmtime(ts))


def test_a_cursor_inside_the_replay_window_is_sent_as_is(monkeypatch):
    """The prod case: 50 minutes behind is inside the hour, so nothing may be clamped away."""
    now = int(time.time())
    behind = now - 50 * 60
    starts = _run(monkeypatch, [_Ev(1, behind)], [_Ev(2, now)], events=2)
    assert starts == [None, behind]


def test_an_older_cursor_is_clamped_just_inside_the_server_window(monkeypatch):
    now = int(time.time())
    starts = _run(monkeypatch, [_Ev(1, now - 2 * 3600)], [_Ev(2, now)], events=2)
    age = int(time.time()) - starts[1]
    assert age < SERVER_REPLAY_S, "an older cursor is rejected by the server"
    assert age >= SERVER_REPLAY_S - 10 * 60, "every minute clamped away is a minute of skipped blocks"


def test_the_skipped_range_is_logged_once_the_stream_is_back(monkeypatch, capsys):
    now = int(time.time())
    old = now - 2 * 3600
    starts = _run(monkeypatch, [_Ev(1, old)], [_Ev(2, now)], [_Ev(3, now)], events=3)
    out = capsys.readouterr().out
    lines = [ln for ln in out.splitlines() if "was not replayed" in ln]
    assert len(lines) == 1, out
    assert f"from {_at(old)} to {_at(starts[1])}" in lines[0]


def test_repeated_clamps_report_the_whole_gap(monkeypatch, capsys):
    """Connections that fail before any event each clamp again; the gap still starts at the cursor."""
    now = int(time.time())
    old = now - 2 * 3600
    starts = _run(monkeypatch, [_Ev(1, old)], [], [], [_Ev(2, now)], events=2)
    lines = [ln for ln in capsys.readouterr().out.splitlines() if "was not replayed" in ln]
    assert len(lines) == 1
    assert f"from {_at(old)} to {_at(starts[3])}" in lines[0]


def test_nothing_is_reported_skipped_when_the_cursor_is_fresh(monkeypatch, capsys):
    now = int(time.time())
    _run(monkeypatch, [_Ev(1, now - 60)], [_Ev(2, now)], events=2)
    assert "was not replayed" not in capsys.readouterr().out
