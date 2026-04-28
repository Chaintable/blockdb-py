# blockdb-py

blockDB Python SDK — 数据层（v1）。

## 包结构

- `blockdb/` —— 用户 API：`Table` / `BlockTable` / `Block` / `Aligned` / `Column` / `filter` / `LogicalType` / `table.Subscribe` / `block_table.Subscribe`
- `grpc_client/` —— blockDB gRPC client，mock + real 双实现，按 `BLOCKDB_CLIENT_MODE=mock` 或 `grpc_client.mode.set_mock(True)` 切换

## 开发

```bash
make proto                         # 生成 pb2 / pb2_grpc 到 grpc_client/proto/_generated/
python -m pytest test/             # mock 模式 smoke test
```

## 切换 mock / real

```python
from grpc_client import mode
mode.set_mock(True)   # 走 in-memory mock
mode.set_mock(False)  # 走 real gRPC（需配置 BLOCKDB_ENDPOINT）
```
