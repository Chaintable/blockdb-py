"""Real implementation: blockDB Meta RPC wrappers.

The four meta services are deployed together behind the dev meta ELB (see _ELBS["meta"] in connection.py):
  TableMetaService  (meta.v1)
  BlockMetaService  (meta.block.v1)
  TimeMetaService   (meta.time.v1)
  ChainMetaService  (meta.chain.v1, read-only)

Return values are all converted to Python dicts. This is an internal advanced interface (create
table / change schema / list / drop) and is not exposed to the user SDK -- the `Table.meta` /
`BlockTable.meta` / `TimeTable.meta` properties all raise NotImplementedError, so this module is
the only way in.
"""

import blockdb._grpc_client as grpc_client  # noqa: F401  # injects the pb2 path

import table_meta_pb2  # noqa: E402
import table_meta_pb2_grpc  # noqa: E402
import block_meta_pb2  # noqa: E402
import block_meta_pb2_grpc  # noqa: E402
import time_meta_pb2  # noqa: E402
import time_meta_pb2_grpc  # noqa: E402
import chain_meta_pb2  # noqa: E402
import chain_meta_pb2_grpc  # noqa: E402

from blockdb._grpc_client import connection  # noqa: E402


# ---------- Table Meta ----------

def _table_to_dict(t) -> dict:
    return {
        "id": t.id,
        "db_location": t.db_location,
        "type": t.type,
        "table_rows": t.table_rows,
        "table_size": t.table_size,
    }


def _column_to_dict(c) -> dict:
    return {"table_id": c.table_id, "name": c.name, "type": c.type, "id": c.id}


def _index_to_dict(i) -> dict:
    return {"table_id": i.table_id, "columns": list(i.columns), "id": i.id}


def _table_metadata_to_dict(m) -> dict:
    return {
        "table": _table_to_dict(m.table),
        "columns": [_column_to_dict(c) for c in m.columns],
        "indexes": [_index_to_dict(i) for i in m.indexes],
    }


def get_table(table_id: str) -> dict:
    stub = connection.get_stub("table_meta", table_meta_pb2_grpc.TableMetaServiceStub)
    resp = stub.GetTable(table_meta_pb2.GetTableRequest(table_id=table_id))
    return _table_metadata_to_dict(resp.table_metadata)


def create_table(table_id: str, type: str = "") -> None:
    stub = connection.get_stub("table_meta", table_meta_pb2_grpc.TableMetaServiceStub)
    stub.CreateTable(table_meta_pb2.CreateTableRequest(table_id=table_id, type=type))


def save_table(table_id: str, columns: list = None, indexes: list = None) -> None:
    """columns / indexes: list[dict]; the dict shape is described by _column_to_dict / _index_to_dict."""
    stub = connection.get_stub("table_meta", table_meta_pb2_grpc.TableMetaServiceStub)
    pb_cols = [
        table_meta_pb2.Column(
            table_id=c.get("table_id", table_id),
            name=c.get("name", ""),
            type=c.get("type", ""),
            id=c.get("id", ""),
        )
        for c in (columns or [])
    ]
    pb_idx = [
        table_meta_pb2.Index(
            table_id=i.get("table_id", table_id),
            columns=list(i.get("columns", [])),
            id=i.get("id", ""),
        )
        for i in (indexes or [])
    ]
    stub.SaveTable(table_meta_pb2.SaveTableRequest(
        table_id=table_id, columns=pb_cols, indexes=pb_idx))


def drop_table(table_id: str) -> None:
    stub = connection.get_stub("table_meta", table_meta_pb2_grpc.TableMetaServiceStub)
    stub.DropTable(table_meta_pb2.DropTableRequest(table_id=table_id))


def list_table(regex: str = ".*", type: str = "") -> list:
    stub = connection.get_stub("table_meta", table_meta_pb2_grpc.TableMetaServiceStub)
    resp = stub.ListTable(table_meta_pb2.ListTableRequest(regex=regex, type=type))
    return [_table_to_dict(t) for t in resp.tables]


# ---------- Block Meta ----------

def _block_table_to_dict(t) -> dict:
    """`start_height` = the table's starting block height: **anything below it is considered
    non-existent**.

    Both server-side write paths enforce it (a block below start_height, or a bundle lying entirely
    below it, is QueryRejected), and consensus heights count from it. So downstream code computing
    a backfill start or looking for holes must not default to 0 -- most tables are 0, but not all
    (and the value can change, see below).

    **Mutable while the table is empty**: the server only allows changing start_height on an empty
    table (changing a non-empty one is rejected), so do not cache it as a constant forever; for a
    table being written it is stable.

    `online_start_height` = where the table's online window starts: **blocks below it can only be
    read a whole bundle at a time**. A read that names such a block (GetBlockRows, GetEvent /
    BatchGetEvents with a block) is answered OutOfRange, and a block write is refused. Only a
    chain's trace and event base tables have one; it is 0 elsewhere, and 0 means no such limit.

    **It moves forward on its own** (the server recomputes it every few minutes, always to a bundle
    start), so read it when needed instead of caching it for the life of a process.
    """
    return {
        "id": t.id,
        "type": t.type,
        "chain_id": t.chain_id,
        "start_height": t.start_height,
        "online_start_height": t.online_start_height,
    }


def _block_column_to_dict(c) -> dict:
    return {"table_id": c.table_id, "name": c.name, "type": c.type, "id": c.id}


def _block_index_to_dict(i) -> dict:
    return {"table_id": i.table_id, "columns": list(i.columns), "id": i.id}


def _block_metadata_to_dict(m) -> dict:
    return {
        "block_table": _block_table_to_dict(m.block_table),
        "block_columns": [_block_column_to_dict(c) for c in m.block_columns],
        "block_indexes": [_block_index_to_dict(i) for i in m.block_indexes],
        "derived_tables": list(m.derived_tables),
    }


def get_block_table(table_id: str) -> dict:
    stub = connection.get_stub("block_meta", block_meta_pb2_grpc.BlockMetaServiceStub)
    resp = stub.GetBlockTable(block_meta_pb2.GetBlockTableRequest(table_id=table_id))
    return _block_metadata_to_dict(resp.block_table_metadata)


def create_block_table(table_id: str, type: str = "", chain_id: str = "") -> None:
    stub = connection.get_stub("block_meta", block_meta_pb2_grpc.BlockMetaServiceStub)
    stub.CreateBlockTable(block_meta_pb2.CreateBlockTableRequest(
        table_id=table_id, type=type, chain_id=chain_id))


def save_block_table(table_id: str, columns: list = None, indexes: list = None) -> None:
    stub = connection.get_stub("block_meta", block_meta_pb2_grpc.BlockMetaServiceStub)
    pb_cols = [
        block_meta_pb2.BlockColumn(
            table_id=c.get("table_id", table_id),
            name=c.get("name", ""),
            type=c.get("type", ""),
            id=c.get("id", ""),
        )
        for c in (columns or [])
    ]
    pb_idx = [
        block_meta_pb2.BlockIndex(
            table_id=i.get("table_id", table_id),
            columns=list(i.get("columns", [])),
            id=i.get("id", ""),
        )
        for i in (indexes or [])
    ]
    stub.SaveBlockTable(block_meta_pb2.SaveBlockTableRequest(
        table_id=table_id, columns=pb_cols, indexes=pb_idx))


def drop_block_table(table_id: str) -> None:
    stub = connection.get_stub("block_meta", block_meta_pb2_grpc.BlockMetaServiceStub)
    stub.DropBlockTable(block_meta_pb2.DropBlockTableRequest(table_id=table_id))


def list_block_tables(regex: str = ".*", type: str = "") -> list:
    stub = connection.get_stub("block_meta", block_meta_pb2_grpc.BlockMetaServiceStub)
    resp = stub.ListBlockTables(block_meta_pb2.ListBlockTablesRequest(regex=regex, type=type))
    return [_block_table_to_dict(t) for t in resp.tables]


# ---------- Chain Meta ----------
# The chain registry: each registered chain and the four base L2 tables holding its data. Rows are
# written by hand in the meta DB, so the service has no write RPCs and does not check that the
# named tables exist.

_CHAIN_STATE_PREFIX = "CHAIN_STATE_"


def _chain_state_name(value: int) -> str:
    """`building` / `ready` / `deprecated`: the same spelling as the meta DB's state column."""
    try:
        name = chain_meta_pb2.ChainState.Name(value)
    except ValueError:  # a state added on the server after this stub was generated
        return str(value)
    return name[len(_CHAIN_STATE_PREFIX):].lower()


def _chain_to_dict(c) -> dict:
    return {
        "id": c.id,
        "block_tid": c.block_tid,
        "tx_tid": c.tx_tid,
        "trace_tid": c.trace_tid,
        "event_tid": c.event_tid,
        "state": _chain_state_name(c.state),
        "evm_chain_id": c.evm_chain_id,
        "logo_url": c.logo_url,
        "name": c.name,
    }


def get_chain(chain_id: str) -> dict:
    """One registered chain; an unregistered chain raises grpc NOT_FOUND."""
    stub = connection.get_stub("chain_meta", chain_meta_pb2_grpc.ChainMetaServiceStub)
    resp = stub.GetChain(chain_meta_pb2.GetChainRequest(chain_id=chain_id))
    return _chain_to_dict(resp.chain)


def list_chains(state: str = None) -> list:
    """All registered chains ordered by id, or only those in `state` (building / ready /
    deprecated). The request field is optional on the wire, so None (every state) and "building"
    (the enum's zero value) stay distinct."""
    req = chain_meta_pb2.ListChainsRequest()
    if state is not None:
        try:
            req.state = chain_meta_pb2.ChainState.Value(_CHAIN_STATE_PREFIX + state.upper())
        except ValueError:
            raise ValueError(f"unknown chain state {state!r}; expected building, ready or "
                             f"deprecated") from None
    stub = connection.get_stub("chain_meta", chain_meta_pb2_grpc.ChainMetaServiceStub)
    resp = stub.ListChains(req)
    return [_chain_to_dict(c) for c in resp.chains]


# ---------- Time Meta ----------

def _time_table_to_dict(t) -> dict:
    return {
        "id": t.id,
        "compact_last_run_at": t.compact_last_run_at,
        "compact_lease_owner": t.compact_lease_owner,
        "compact_lease_until": t.compact_lease_until,
        "compact_state": t.compact_state,
    }


def _time_column_to_dict(c) -> dict:
    return {"table_id": c.table_id, "name": c.name, "type": c.type, "id": c.id}


def _time_metadata_to_dict(m) -> dict:
    return {
        "time_table": _time_table_to_dict(m.time_table),
        "time_columns": [_time_column_to_dict(c) for c in m.time_columns],
        "derived_tables": list(m.derived_tables),
    }


def get_time_table(table_id: str) -> dict:
    stub = connection.get_stub("time_meta", time_meta_pb2_grpc.TimeMetaServiceStub)
    resp = stub.GetTimeTable(time_meta_pb2.GetTimeTableRequest(table_id=table_id))
    return _time_metadata_to_dict(resp.time_table_metadata)


def create_time_table(table_id: str) -> None:
    stub = connection.get_stub("time_meta", time_meta_pb2_grpc.TimeMetaServiceStub)
    stub.CreateTimeTable(time_meta_pb2.CreateTimeTableRequest(table_id=table_id))


def save_time_table(table_id: str, id_type: str = "") -> None:
    """id_type: the logical type of the business primary key (STRING / HASH / ADDRESS / TOKENID / TXID / BLOCKID / CHAINID)."""
    stub = connection.get_stub("time_meta", time_meta_pb2_grpc.TimeMetaServiceStub)
    stub.SaveTimeTable(time_meta_pb2.SaveTimeTableRequest(table_id=table_id, id_type=id_type))


def drop_time_table(table_id: str) -> None:
    stub = connection.get_stub("time_meta", time_meta_pb2_grpc.TimeMetaServiceStub)
    stub.DropTimeTable(time_meta_pb2.DropTimeTableRequest(table_id=table_id))


def list_time_tables(regex: str = ".*") -> list:
    stub = connection.get_stub("time_meta", time_meta_pb2_grpc.TimeMetaServiceStub)
    resp = stub.ListTimeTables(time_meta_pb2.ListTimeTablesRequest(regex=regex))
    return [_time_table_to_dict(t) for t in resp.tables]
