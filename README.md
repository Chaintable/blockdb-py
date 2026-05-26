# blockdb-py

ChainTable blockDB Python SDK —— 数据层。

## 包

- `blockdb/` —— 用户 API
  - `Table` —— L1 行级表（`get_row` / `batch_get_rows` / `filter_rows` / `scan` / `upsert_rows` / `delete_rows`）
  - `BlockTable` / `Block` —— L2 区块表（`get_event` / `get_state` / `get_block_rows` / `upsert_block`）
  - `TimeTable` —— L2 时间表（`get_value` / `upsert_time_rows`），描述对象随物理时间变化的状态序列
  - `blockdb.block_table.Subscribe` —— L2 订阅（区块流）
  - `blockdb.block_table.Aligned` —— 多表区块对齐
  - `Column` / `filter` —— Filter AST
  - `LogicalType` —— 列类型枚举 + SQL 类型别名归一化
  - meta API：`list_table` / `get_table` / `create_table` / `save_table` / `drop_table` 及 `*_block_table` / `*_time_table` 变体
- `blockdb/_grpc_client/` —— 内部 gRPC 客户端，用户一般不直接 import

## 安装

```bash
pip install git+https://github.com/Chaintable/blockdb-py.git@main
```

## 配置

默认连 **dev k8s** 集群：每个 service 一个 ELB（统一在 :80 暴露 gRPC），SDK 内置了
这组 endpoint，开箱即用，无需配置 host。只需选 real / mock：

```bash
export BLOCKDB_CLIENT_MODE=real            # real / mock
```

如果要连「单 host + 多端口」的环境（dev2 / 本地起的整套 cluster，端口 9205-9217），
设 `BLOCKDB_HOST` 即可，SDK 内部按 service 拆端口：

```bash
export BLOCKDB_HOST=172.24.163.216         # 单 host 多端口模式
```

也可以按 service 单独覆盖：`export BLOCKDB_TABLE_READ_ENDPOINT=host:port`。

也支持运行时切 mock 模式：`from blockdb._grpc_client import mode; mode.set_mock(True)`。

## 快速上手

### L2 Subscribe + 单表订阅区块

```python
from blockdb import BlockTable
from blockdb.block_table import Subscribe   # L2 Subscribe（与 blockdb.table.Subscribe 同名，走子包 import）

t = BlockTable("chaintable.trace.eth")
sub = Subscribe(tables=[t])
for table_id, block in sub.listen():
    print(block.id, block.height, block.timestamp)
```

### L1 行级读写

```python
from blockdb import Table

events = Table("chaintable.event.eth")
row = events.get_row("0xabc...")
batch = events.batch_get_rows(["0xabc...", "0xdef..."])
events.upsert_rows([{"id": "0x...", "name": "x"}], sync=True)
```

### L2 Time Table 读写

```python
from blockdb import TimeTable

t = TimeTable("time_table_demo")

# 写：往某时间桶批量 upsert（time_at 由 SDK 自动「向后取整、秒归零」对齐到整分钟）
job_id = t.upsert_time_rows("2026-05-18 17:04:35", [
    {"id": "0xabc...", "value": 123.456},
], sync=True)

# 读：查 row 在该时间桶时的状态（读也按同样规则对齐：17:04:35 落在 17:05:00 桶）
row = t.get_value("0xabc...", "2026-05-18 17:04:40")
# -> {"id": "0xabc...", "value": 123.456, "time_at": "2026-05-18 17:05:00"}
```

> time_at 接受 `str`（`YYYY-MM-DD HH:MM[:SS]`）或 `datetime`。对齐逻辑见
> `blockdb.time_table.align_time_at`。

Meta（建表 / 设置业务主键类型 / 列表 / 删表）走 `TimeMetaService`：

```python
from blockdb._grpc_client import blockdb as c

c.create_time_table("time_table_demo")
c.save_time_table("time_table_demo", id_type="ADDRESS")  # 业务主键的逻辑类型
print(c.list_time_tables(regex="time_table_.*"))
print(t.meta)  # -> {"time_table": {...}, "time_columns": [...], "derived_tables": [...]}
```

业务主键 `id_type` 可选：`STRING` / `HASH` / `ADDRESS` / `TOKENID` / `TXID` / `BLOCKID` / `CHAINID`。
表结构是固定的（`id` / `time_at` / `value`），建表后用户只能改 `id` 的逻辑类型。

### Meta：建表 / 改 schema

```python
from blockdb._grpc_client import blockdb as c

# 1) 建一个 event 类型 BlockTable
c.create_block_table("token.token_transfer.eth", type="event", chain_id="eth")

# 2) 加业务列（id/block_*/block_id 由 server 自动管理，类型不能改；其余追加）
c.save_table("token.token_transfer.eth", columns=[
    {"name": "id",              "type": "HASH"},        # 保持 server 默认
    {"name": "block_height",    "type": "INTEGER"},
    {"name": "block_timestamp", "type": "TIMESTAMP"},
    {"name": "block_id",        "type": "TX_HASH"},
    {"name": "token_id",        "type": "ADDRESS"},
    {"name": "from_addr",       "type": "ADDRESS"},
    {"name": "to_addr",         "type": "ADDRESS"},
    {"name": "value",           "type": "FLOAT"},
    {"name": "tx_id",           "type": "TXID"},
])
```

## 已知约束 / 注意事项

- **`save_table` 是覆盖式的**：必须把已有的所有列（含 server 自动建的 `id` / `block_height` / `block_timestamp` / `block_id`）一并传进去；缺列会被删，类型不一致 server 直接 reject (`column type change is not allowed`)。
- **Subscribe 不暴露顶层名**：L1 / L2 同名，必须从子包 import（`blockdb.table.Subscribe` vs `blockdb.block_table.Subscribe`）。
- **L1 Subscribe / Scan 暂未在 dev 上线**：Phase 2 已实现，等服务端开放再启用，目前调用会拿到 `NotImplementedError`。
- **mock 模式**：`table_mock` / `subscribe_mock` 提供进程内 dict + 假 stream。

## 相关 proto

仓库内 `blockdb/_grpc_client/proto/`：

- `common.proto` —— 公共类型
- `l1.proto` —— L1（`TableReadService` / `TableWriteService`）
- `l2.proto` —— L2（`BlockReadService` / `BlockWriteService` / `L2BlockReadService` / `BlockSubscribeService`）
- `time.proto` —— L2 时间表（`TimeReadService` / `TimeWriteService`）
- `time_meta.proto` —— `meta.time.v1.TimeMetaService`
- `table_meta.proto` —— `meta.v1.TableMetaService`
- `block_meta.proto` —— `meta.block.v1.BlockMetaService`

`make proto` 用 `grpcio-tools` 重新生成 `_generated/*_pb2*.py`。

## 设计文档

- `docs/blockdb_proto_full.md` —— 服务端 proto 全集
- `docs/blockdb_test_doc.md` —— 接口联调清单
