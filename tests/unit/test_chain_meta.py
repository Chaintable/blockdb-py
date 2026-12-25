"""get_chain / list_chains: ChainMetaService responses become dicts, and the optional state filter
is only sent when asked for."""

import pytest

from blockdb._grpc_client import blockdb as client
from blockdb._grpc_client.blockdb import meta

import chain_meta_pb2


def _chain(cid, state):
    return chain_meta_pb2.Chain(
        id=cid, block_tid=f"chain.block.{cid}", tx_tid=f"chain.tx.{cid}",
        trace_tid=f"chain.trace.{cid}", event_tid=f"chain.event.{cid}", state=state,
        evm_chain_id=8453, logo_url=f"https://logo/{cid}.png", name=f"Chain {cid}")


class _Stub:
    def __init__(self, chains):
        self.chains = chains
        self.requests = []

    def GetChain(self, req):
        self.requests.append(req)
        return chain_meta_pb2.GetChainResponse(chain=self.chains[0])

    def ListChains(self, req):
        self.requests.append(req)
        return chain_meta_pb2.ListChainsResponse(chains=self.chains)


@pytest.fixture
def stub(monkeypatch):
    s = _Stub([_chain("eth", chain_meta_pb2.CHAIN_STATE_READY),
               _chain("op", chain_meta_pb2.CHAIN_STATE_BUILDING)])
    monkeypatch.setattr(meta.connection, "get_stub", lambda kind, cls: s)
    return s


def test_get_chain_returns_every_registry_field(stub):
    got = client.get_chain("eth")
    assert stub.requests[0].chain_id == "eth"
    assert got == {
        "id": "eth",
        "block_tid": "chain.block.eth",
        "tx_tid": "chain.tx.eth",
        "trace_tid": "chain.trace.eth",
        "event_tid": "chain.event.eth",
        "state": "ready",
        "evm_chain_id": 8453,
        "logo_url": "https://logo/eth.png",
        "name": "Chain eth",
    }


def test_list_chains_without_state_sends_no_filter(stub):
    got = client.list_chains()
    assert not stub.requests[0].HasField("state")
    assert [(c["id"], c["state"]) for c in got] == [("eth", "ready"), ("op", "building")]


def test_list_chains_building_is_sent_although_it_is_the_zero_value(stub):
    client.list_chains("building")
    req = stub.requests[0]
    assert req.HasField("state")
    assert req.state == chain_meta_pb2.CHAIN_STATE_BUILDING


def test_list_chains_state_is_case_insensitive(stub):
    client.list_chains("Deprecated")
    assert stub.requests[0].state == chain_meta_pb2.CHAIN_STATE_DEPRECATED


def test_list_chains_rejects_unknown_state_before_calling(stub):
    with pytest.raises(ValueError, match="unknown chain state 'live'"):
        client.list_chains("live")
    assert stub.requests == []


def test_state_added_on_server_later_is_kept_as_its_number(stub):
    stub.chains = [_chain("eth", 7)]
    assert client.get_chain("eth")["state"] == "7"
