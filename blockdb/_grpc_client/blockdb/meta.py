"""Real 实现：blockDB Meta RPC 封装.

每个 meta service 在 dev1 server 上各自一个端口（见 connection.py 的 _SERVER_PORTS）：
  TableMetaService  (meta.v1)        :9305
  BlockMetaService  (meta.block.v1)  :9306
  TimeMetaService   (meta.time.v1)   :9309

返回值统一转 Python dict。属于内部进阶接口（建表 / 改 schema / 列表 / 删表），
对用户 SDK 不暴露——`Table.meta` / `BlockTable.meta` / `TimeTable.meta` 三个 property
都统一抛 NotImplementedError，需要时只能从这里走。
"""

import blockdb._grpc_client as grpc_client  # noqa: F401  # pb2 path 注入

import table_meta_pb2  # noqa: E402
import table_meta_pb2_grpc  # noqa: E402
import block_meta_pb2  # noqa: E402
import block_meta_pb2_grpc  # noqa: E402
import time_meta_pb2  # noqa: E402
import time_meta_pb2_grpc  # noqa: E402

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
    stub = table_meta_pb2_grpc.TableMetaServiceStub(connection.table_meta_channel())
    resp = stub.GetTable(table_meta_pb2.GetTableRequest(table_id=table_id))
    return _table_metadata_to_dict(resp.table_metadata)


def create_table(table_id: str, type: str = "") -> None:
    stub = table_meta_pb2_grpc.TableMetaServiceStub(connection.table_meta_channel())
    stub.CreateTable(table_meta_pb2.CreateTableRequest(table_id=table_id, type=type))


def save_table(table_id: str, columns: list = None, indexes: list = None) -> None:
    """columns / indexes: list[dict]，dict 格式见 _column_to_dict / _index_to_dict."""
    stub = table_meta_pb2_grpc.TableMetaServiceStub(connection.table_meta_channel())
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
    stub = table_meta_pb2_grpc.TableMetaServiceStub(connection.table_meta_channel())
    stub.DropTable(table_meta_pb2.DropTableRequest(table_id=table_id))


def list_table(regex: str = ".*", type: str = "") -> list:
    stub = table_meta_pb2_grpc.TableMetaServiceStub(connection.table_meta_channel())
    resp = stub.ListTable(table_meta_pb2.ListTableRequest(regex=regex, type=type))
    return [_table_to_dict(t) for t in resp.tables]


# ---------- Block Meta ----------

def _block_table_to_dict(t) -> dict:
    return {"id": t.id, "type": t.type, "chain_id": t.chain_id}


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
    stub = block_meta_pb2_grpc.BlockMetaServiceStub(connection.block_meta_channel())
    resp = stub.GetBlockTable(block_meta_pb2.GetBlockTableRequest(table_id=table_id))
    return _block_metadata_to_dict(resp.block_table_metadata)


def create_block_table(table_id: str, type: str = "", chain_id: str = "") -> None:
    stub = block_meta_pb2_grpc.BlockMetaServiceStub(connection.block_meta_channel())
    stub.CreateBlockTable(block_meta_pb2.CreateBlockTableRequest(
        table_id=table_id, type=type, chain_id=chain_id))


def save_block_table(table_id: str, columns: list = None, indexes: list = None) -> None:
    stub = block_meta_pb2_grpc.BlockMetaServiceStub(connection.block_meta_channel())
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
    stub = block_meta_pb2_grpc.BlockMetaServiceStub(connection.block_meta_channel())
    stub.DropBlockTable(block_meta_pb2.DropBlockTableRequest(table_id=table_id))


def list_block_tables(regex: str = ".*", type: str = "") -> list:
    stub = block_meta_pb2_grpc.BlockMetaServiceStub(connection.block_meta_channel())
    resp = stub.ListBlockTables(block_meta_pb2.ListBlockTablesRequest(regex=regex, type=type))
    return [_block_table_to_dict(t) for t in resp.tables]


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
    stub = time_meta_pb2_grpc.TimeMetaServiceStub(connection.time_meta_channel())
    resp = stub.GetTimeTable(time_meta_pb2.GetTimeTableRequest(table_id=table_id))
    return _time_metadata_to_dict(resp.time_table_metadata)


def create_time_table(table_id: str) -> None:
    stub = time_meta_pb2_grpc.TimeMetaServiceStub(connection.time_meta_channel())
    stub.CreateTimeTable(time_meta_pb2.CreateTimeTableRequest(table_id=table_id))


def save_time_table(table_id: str, id_type: str = "") -> None:
    """id_type: 业务主键的逻辑类型 (STRING / HASH / ADDRESS / TOKENID / TXID / BLOCKID / CHAINID)。"""
    stub = time_meta_pb2_grpc.TimeMetaServiceStub(connection.time_meta_channel())
    stub.SaveTimeTable(time_meta_pb2.SaveTimeTableRequest(table_id=table_id, id_type=id_type))


def drop_time_table(table_id: str) -> None:
    stub = time_meta_pb2_grpc.TimeMetaServiceStub(connection.time_meta_channel())
    stub.DropTimeTable(time_meta_pb2.DropTimeTableRequest(table_id=table_id))


def list_time_tables(regex: str = ".*") -> list:
    stub = time_meta_pb2_grpc.TimeMetaServiceStub(connection.time_meta_channel())
    resp = stub.ListTimeTables(time_meta_pb2.ListTimeTablesRequest(regex=regex))
    return [_time_table_to_dict(t) for t in resp.tables]
