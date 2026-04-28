# blockdb-py

ChainTable blockDB Python SDK —— 数据层。

## 包

- `blockdb/` —— 用户 API：`Table` / `BlockTable` / `Block` / `Aligned` / `Column` / `filter` / `LogicalType` / `Subscribe`（L1 / L2）

## 安装

```bash
pip install git+https://github.com/Chaintable/blockdb-py.git@main
```

## 快速上手

```python
from blockdb import BlockTable, Aligned
from blockdb.block_table import Subscribe

t = BlockTable("ethereum.trace")
sub = Subscribe(tables=[t])
for _, block in sub.listen():
    ...   # block.id / block.height / block.timestamp
```
