"""Real 实现：blockDB Meta RPC 封装.

三个 meta service 同部署在 dev 的 meta ELB 上（见 connection.py 的 _ELBS["meta"]）：
  TableMetaService  (meta.v1)
  BlockMetaService  (meta.block.v1)
  TimeMetaService   (meta.time.v1)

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
    stub = connection.get_stub("table_meta", table_meta_pb2_grpc.TableMetaServiceStub)
    resp = stub.GetTable(table_meta_pb2.GetTableRequest(table_id=table_id))
    return _table_metadata_to_dict(resp.table_metadata)


def create_table(table_id: str, type: str = "") -> None:
    stub = connection.get_stub("table_meta", table_meta_pb2_grpc.TableMetaServiceStub)
    stub.CreateTable(table_meta_pb2.CreateTableRequest(table_id=table_id, type=type))


def save_table(table_id: str, columns: list = None, indexes: list = None) -> None:
    """columns / indexes: list[dict]，dict 格式见 _column_to_dict / _index_to_dict."""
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
    """`start_height` = 该表的起始区块高度：**比它低的高度视为不存在**。

    服务端两条写入路径都按它拦（低于 start_height 的块 / 整个区间都在它之下的 bundle
    一律 QueryRejected），共识高度也从它起算。所以下游算回填起点、判空洞时不能再默认
    从 0 起——多数表是 0，但不是所有（2026-08-18 实测 `alphacop.st2.eth` = 25723889；
    这值本身也会变，见下）。

    **空表期间可变**：服务端只允许改空表的 start_height（非空表改会被拒），所以别把它
    当常量长期缓存；一张正在写的表倒是稳定的。
    """
    return {
        "id": t.id,
        "type": t.type,
        "chain_id": t.chain_id,
        "start_height": t.start_height,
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
    """id_type: 业务主键的逻辑类型 (STRING / HASH / ADDRESS / TOKENID / TXID / BLOCKID / CHAINID)。"""
    stub = connection.get_stub("time_meta", time_meta_pb2_grpc.TimeMetaServiceStub)
    stub.SaveTimeTable(time_meta_pb2.SaveTimeTableRequest(table_id=table_id, id_type=id_type))


def drop_time_table(table_id: str) -> None:
    stub = connection.get_stub("time_meta", time_meta_pb2_grpc.TimeMetaServiceStub)
    stub.DropTimeTable(time_meta_pb2.DropTimeTableRequest(table_id=table_id))


def list_time_tables(regex: str = ".*") -> list:
    stub = connection.get_stub("time_meta", time_meta_pb2_grpc.TimeMetaServiceStub)
    resp = stub.ListTimeTables(time_meta_pb2.ListTimeTablesRequest(regex=regex))
    return [_time_table_to_dict(t) for t in resp.tables]
