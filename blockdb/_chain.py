"""The chains BlockDB serves, read from its chain registry.

BlockDB registers each chain with its four base tables and a state, so a script that runs once per
chain loops over `list_chains()` instead of keeping its own list:

    from blockdb import EventTable, list_chains

    for chain in list_chains():
        print(chain["id"], EventTable(chain["trace_tid"]).get_consensus_height())

The registry is maintained by BlockDB and read on every call; nothing is cached here.
"""

import grpc

from blockdb._errors import BlockDBRpcError, _wrap
from blockdb._grpc_client import blockdb as _client


def list_chains(state="ready") -> list:
    """The registered chains ordered by id, one dict each:

        {"id": "eth", "block_tid": "chain.block.eth", "tx_tid": "chain.tx.eth",
         "trace_tid": "chain.trace.eth", "event_tid": "chain.event.eth", "state": "ready",
         "evm_chain_id": 1, "logo_url": "https://...", "name": "Ethereum"}

    `evm_chain_id` is the chain's EVM network number (an int) and `name` its display name; every
    API here takes `id`, not those two.

    state: "ready" (the default) lists the chains in service; "building" the ones whose tables are
    still being set up; "deprecated" retired ones; None every chain whatever its state.
    """
    try:
        return _client.list_chains(state)
    except BlockDBRpcError:
        raise
    except grpc.RpcError as err:
        raise _wrap("list_chains", None, err) from err


def get_chain(chain_id: str) -> dict:
    """One registered chain, in the same shape as an item of `list_chains()`. A chain BlockDB has
    not registered raises a `grpc.RpcError` with status NOT_FOUND."""
    api = f"get_chain({chain_id!r})"
    try:
        return _client.get_chain(chain_id)
    except BlockDBRpcError:
        raise
    except grpc.RpcError as err:
        if err.code() == grpc.StatusCode.NOT_FOUND:
            raise BlockDBRpcError(
                f"{api} failed: BlockDB has not registered this chain; list_chains(None) lists "
                f"every registered chain [NOT_FOUND: {err.details() or ''}]", err) from err
        raise _wrap(api, None, err) from err
