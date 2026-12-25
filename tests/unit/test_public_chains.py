"""blockdb.list_chains / get_chain: the public face of the chain registry. Lists chains in service
by default, and a failed call names the API while keeping its gRPC status."""

import grpc
import pytest

import blockdb
from blockdb import get_chain, list_chains
from blockdb._errors import BlockDBRpcError
from blockdb._grpc_client import blockdb as client

ETH = {"id": "eth", "block_tid": "chain.block.eth", "tx_tid": "chain.tx.eth",
       "trace_tid": "chain.trace.eth", "event_tid": "chain.event.eth", "state": "ready",
       "evm_chain_id": 1, "logo_url": "https://logo/eth.png", "name": "Ethereum"}


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details):
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


def failing(monkeypatch, name, err):
    def fn(*args, **kwargs):
        raise err
    monkeypatch.setattr(client, name, fn)


def test_exported_from_the_package_root():
    assert {"list_chains", "get_chain"} <= set(blockdb.__all__)


def test_list_chains_defaults_to_chains_in_service(monkeypatch):
    asked = []
    monkeypatch.setattr(client, "list_chains", lambda state: asked.append(state) or [ETH])
    assert list_chains() == [ETH]
    assert asked == ["ready"]


def test_list_chains_none_lists_every_state(monkeypatch):
    asked = []
    monkeypatch.setattr(client, "list_chains", lambda state: asked.append(state) or [])
    list_chains(None)
    list_chains("building")
    assert asked == [None, "building"]


def test_get_chain_returns_the_registry_entry(monkeypatch):
    monkeypatch.setattr(client, "get_chain", lambda chain_id: dict(ETH, id=chain_id))
    assert get_chain("eth") == ETH


def test_unregistered_chain_says_so_and_keeps_not_found(monkeypatch):
    failing(monkeypatch, "get_chain", FakeRpcError(grpc.StatusCode.NOT_FOUND, "chain bsc2 not found"))
    with pytest.raises(BlockDBRpcError) as info:
        get_chain("bsc2")
    err = info.value
    assert isinstance(err, grpc.RpcError)
    assert err.code() == grpc.StatusCode.NOT_FOUND
    assert str(err).startswith("get_chain('bsc2') failed: BlockDB has not registered this chain")
    assert "chain bsc2 not found" in str(err)


def test_other_failures_name_the_api(monkeypatch):
    failing(monkeypatch, "list_chains", FakeRpcError(grpc.StatusCode.UNAVAILABLE, "connection refused"))
    with pytest.raises(BlockDBRpcError) as info:
        list_chains()
    assert str(info.value) == "list_chains failed: UNAVAILABLE: connection refused"
    assert info.value.code() == grpc.StatusCode.UNAVAILABLE


def test_unknown_state_is_rejected_before_any_call():
    with pytest.raises(ValueError, match="unknown chain state 'live'"):
        list_chains("live")
