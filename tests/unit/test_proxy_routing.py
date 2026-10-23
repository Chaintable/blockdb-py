"""Every service goes through the proxy over UDS.

Only connection._proxy_target() and _channel are exercised; no real connection is made.
"""

import pytest

from blockdb._grpc_client import connection

_ALL_KINDS = [
    "table_read", "table_write", "table_scan",
    "block_read", "block_blockread", "block_write", "block_subscribe",
    "time_read", "time_write",
    "table_meta", "block_meta", "time_meta",
]


def test_proxy_env_routes_all_to_uds(monkeypatch):
    monkeypatch.setenv(connection._PROXY_ENV, "/var/task/proxy.sock")
    for kind in _ALL_KINDS:
        target = connection._proxy_target()
        assert target == "unix:/var/task/proxy.sock"


def test_no_proxy_env_raises(monkeypatch):
    monkeypatch.delenv(connection._PROXY_ENV, raising=False)
    with pytest.raises(RuntimeError, match="PROXY_SOCKET_PATH not set"):
        connection._proxy_target()


def test_channel_functions_have_no_endpoint_param(monkeypatch):
    """No channel helper takes an endpoint argument (there is no way around the proxy)."""
    import inspect
    fns = [
        connection.table_read_channel, connection.table_write_channel,
        connection.block_read_channel, connection.block_blockread_channel,
        connection.block_write_channel, connection.block_subscribe_channel,
        connection.time_read_channel, connection.time_write_channel,
        connection.time_meta_channel, connection.table_meta_channel,
        connection.block_meta_channel, connection.table_scan_channel,
    ]
    for fn in fns:
        params = inspect.signature(fn).parameters
        assert "endpoint" not in params, f"{fn.__name__} should not have endpoint param"


def test_log_route_prints_once_per_kind(monkeypatch, capsys):
    monkeypatch.setattr(connection, "_logged_kinds", set())
    connection._log_route("table_read", "unix:/x.sock", "proxy(UDS)")
    connection._log_route("table_read", "unix:/x.sock", "proxy(UDS)")
    out = capsys.readouterr().out
    assert out.count("kind=table_read") == 1
    assert "via=proxy(UDS)" in out
    assert "target=unix:/x.sock" in out
