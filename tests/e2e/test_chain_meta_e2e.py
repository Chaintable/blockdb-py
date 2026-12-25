"""ChainMetaService through the real proxy (production, read-only). Skipped when
PROXY_SOCKET_PATH is unset, so it never runs in CI.

    PROXY_SOCKET_PATH=/path/to/proxy.sock python -m pytest tests/e2e/test_chain_meta_e2e.py -q
"""

import os

import grpc
import pytest

from blockdb._grpc_client.blockdb import get_block_table, get_chain, list_chains

pytestmark = pytest.mark.skipif(not os.environ.get("PROXY_SOCKET_PATH"),
                                reason="needs a proxy (PROXY_SOCKET_PATH)")


def test_list_chains_returns_registered_chains():
    chains = list_chains()
    assert chains, "the registry is empty"
    assert [c["id"] for c in chains] == sorted(c["id"] for c in chains)
    for c in chains:
        assert c["state"] in ("building", "ready", "deprecated")
        assert all(c[k] for k in ("block_tid", "tx_tid", "trace_tid", "event_tid"))
        assert c["evm_chain_id"] > 0 and c["logo_url"] and c["name"], c["id"]


def test_list_chains_filters_by_state():
    ready = list_chains("ready")
    assert ready and all(c["state"] == "ready" for c in ready)
    assert {c["id"] for c in ready} <= {c["id"] for c in list_chains()}


def test_get_chain_names_existing_block_tables():
    chain = get_chain("eth")
    assert chain["id"] == "eth"
    assert (chain["evm_chain_id"], chain["name"]) == (1, "Ethereum")
    for key in ("block_tid", "tx_tid", "trace_tid", "event_tid"):
        meta = get_block_table(chain[key])
        assert meta["block_table"]["chain_id"] == "eth"


def test_get_chain_unregistered_is_not_found():
    with pytest.raises(grpc.RpcError) as e:
        get_chain("no_such_chain")
    assert e.value.code() == grpc.StatusCode.NOT_FOUND
