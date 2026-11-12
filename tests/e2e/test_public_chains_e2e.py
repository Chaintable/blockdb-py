"""blockdb.list_chains / get_chain through the real proxy (production, read-only): loop over the
chains in service the way a per-chain script does. Skipped when PROXY_SOCKET_PATH is unset.

    PROXY_SOCKET_PATH=/path/to/proxy.sock python -m pytest tests/e2e/test_public_chains_e2e.py -q
"""

import os

import grpc
import pytest

from blockdb import EventTable, get_chain, list_chains
from blockdb._errors import BlockDBRpcError

pytestmark = pytest.mark.skipif(not os.environ.get("PROXY_SOCKET_PATH"),
                                reason="needs a proxy (PROXY_SOCKET_PATH)")


def test_every_chain_in_service_has_live_base_tables():
    chains = list_chains()
    assert chains and all(c["state"] == "ready" for c in chains)
    for c in chains:
        for key in ("block_tid", "tx_tid", "trace_tid", "event_tid"):
            assert EventTable(c[key]).get_consensus_height() >= 0, (c["id"], key)


def test_none_lists_at_least_the_chains_in_service():
    assert {c["id"] for c in list_chains()} <= {c["id"] for c in list_chains(None)}


def test_get_chain_matches_list_chains():
    first = list_chains()[0]
    assert get_chain(first["id"]) == first


def test_unregistered_chain_is_not_found():
    with pytest.raises(BlockDBRpcError) as info:
        get_chain("no_such_chain")
    assert info.value.code() == grpc.StatusCode.NOT_FOUND
    assert "has not registered this chain" in str(info.value)
