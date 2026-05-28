# blockdb-py

> ChainTable blockDB Python SDK —— **数据层**。
> 给数据组的快速上手 + 场景指南。
> 想看完整 API 字典？跳转 [`docs/api_reference.md`](docs/api_reference.md)。

---

## 安装

```bash
pip install git+https://github.com/Chaintable/blockdb-py.git@main
```

环境开箱即用，无需配置 host：SDK 内置了 dev 集群每个 service 的 endpoint。

---

## 🚀 3 分钟快速上手 (Quick Start)

最常见的动作是：拿到一张表，按主键查一行。

```python
from blockdb import Table

# 1) 构造一个指向具体 table_id 的 L1（行级）表实例
#    table_id 就是数据组日常用的表名，比如 "demo.event_log"
events = Table("demo.event_log")

# 2) 按业务主键快速读取单行；不存在返回 None
row = events.get_row("evt_001")
print(f"Row data: {row}")

# 3) 批量读取多个主键
rows = events.batch_get_rows(["evt_001", "evt_002", "evt_003"])
for r in rows:
    print(r)

# 4) 想直接得到 pandas DataFrame 做后续清洗？一行话搞定
import pandas as pd
df = pd.DataFrame(rows)
```

> 💡 表分两层：
>
> - **L1**（`Table`）—— 纯行级表，按主键读写。
> - **L2**（`BlockTable` / `TimeTable`）—— BlockDB 为**链上数据**定制的业务抽象层，常见命名是 `chaintable.event.eth` / `chaintable.trace.eth` / `token.token_transfer.eth` 这种；要订阅区块流、查 block / event / state 用 `BlockTable`。
>
> 每张 L2 表底下都有一组 L1 行级映射子表，所以 `Table` 类**也能**用来读这些子表（例如 `Table(f"{l2_name}._height")`，这是 `Aligned` 内部查共识高度的用法）。
> 所有"查"方法都返回 `dict` / `list[dict]`，可直接喂给 pandas。

---

## 💡 核心数据业务场景 Cookbook

### 场景 2.1 — 大表流式条件过滤（SQL `WHERE` 替代方案）

**场景描述**
日常分析里，你可能需要从一张 L1 表里捞「`created_at >= 1700000000`，且事件名是 `login` 或 `signup`」的所有行。SDK 提供两种姿势：

- 条件简单、结果数可控 → `filter_rows(...)` 一次性拿回 list。
- 表很大、结果可能上百万行 → `scan_iter(...)` 流式逐行 yield，**绝不会把全表压进内存**。

**示例代码**

```python
from blockdb import Table, Column, filter

events = Table("demo.event_log")

# 用 Column + filter 拼条件
# 等价 SQL: WHERE created_at >= 1700000000 AND name IN ('login', 'signup')
where = filter(
    (Column("created_at") >= 1700000000)
    & Column("name").in_(["login", "signup"])
)

# 姿势 A：结果小（< 几万行），一次性拿
hits = events.filter_rows(
    filters=where,
    order_by="created_at asc",
    limit=200,
)
print(f"got {len(hits)} rows")

# 姿势 B：结果大（几百万行），流式逐行处理；内存稳定 O(1)
import pandas as pd

def gen():
    for row in events.scan_iter("SELECT * FROM demo.event_log WHERE name = 'login'"):
        # 这里就是单行 dict，可以做过滤 / 转换
        yield row

# 比如先攒 10k 行就 flush 一次到 DataFrame
batch = []
for row in gen():
    batch.append(row)
    if len(batch) >= 10000:
        df = pd.DataFrame(batch)
        # ... 做你的下游处理（写盘、聚合、写回另一张表 ...）
        batch.clear()
if batch:
    df = pd.DataFrame(batch)
```

**最佳实践提示**

- `Column("col") <op> value` 拼出来的表达式支持 `&`（AND）、`|`（OR）、`~`（NOT），用括号写比 SQL 还清晰。`Column.in_([...])` 对应 `IN (...)`。
- `filter_rows` 的 `filters` 不传就是全表过滤，`limit=0` 表示不限。
- 表大于 10w 行就**默认用 `scan_iter`**——它走 server-streaming，逐行 yield，内存占用与行数无关。

---

### 场景 2.2 — 跨表 / 多表区块高度对齐订阅（L2 实时流）

**场景描述**
做实时分析时，常见需求是：
> 「`trace` 表每出一个 block 我要消费一次，但前提是 `token` 和 `addr` 这两张依赖表也已经把这个高度处理完了。」

直接订阅会拿到乱序的多表事件，逻辑很乱。`Aligned` 就是把这件事**自动做掉**的状态机：

- **trigger 表（`loose_align`）**：你真正想消费的事件源。
- **depends 表（`strict_align`）**：必须先 ready 的依赖表。
  Aligned 会自动检查依赖表的"共识高度"（已处理到哪个高度），只有 **trigger 表在 H 上 ready，且每个 depends 表的共识高度 ≥ H** 时，才把这个高度的 Block yield 出来。每个高度只 yield 一次。

**示例代码**

```python
from blockdb import BlockTable, Aligned
from blockdb.block_table import Subscribe   # L2 Subscribe 走子包 import

# 1) 准备三张表：一张作为 trigger，两张作为 depends
trace = BlockTable("chaintable.trace.eth")            # 我要消费的源
token = BlockTable("token.token_transfer.eth")        # 依赖：token 必须已处理到该高度
addr  = BlockTable("address.addresses.eth")           # 依赖：addr 必须已处理到该高度

# 2) Subscribe 同时订阅这三张表的区块流
sub = Subscribe(tables=[trace, token, addr])

# 3) 用 Aligned 包一层，做对齐
aligned = Aligned(
    sub,
    loose_align=[trace],          # trigger 表
    strict_align=[token, addr],   # depends 表
)

# 4) 像消费普通 generator 一样消费已对齐的 Block 流
for block in aligned.listen():
    print(f"safe to consume trace @ height={block.height}, block_id={block.id}")
    # 此刻 trace / token / addr 在 block.height 都已经 ready，你的下游逻辑可以放心跑
    # rows = trace.get_block_rows(block)
    # ... 做你的聚合 / 下游写入 ...
```

**最佳实践提示**

- `Subscribe` 内部有重连机制：异常会自动用最新游标重连，正常 stream 结束才退出。**直接 `for ... in aligned.listen():` 即可**，不需要自己写 try/except 重试。
- 不需要多表对齐？只订阅一张表就好：
  ```python
  for table_id, block in Subscribe(tables=[trace]).listen():
      ...
  ```
- 依赖表如果漏处理了中间块（含空块没提交），"共识高度"会停在 gap 前——这就是 `Aligned` 想要的语义：**没全 ready 的高度坚决不放行**。所以驱动侧要保证每个块都提交 task（空块提交空 task 推进 watermark）。

---

### 场景 2.3 — 时序状态查询与写入（TimeTable）

**场景描述**
有些数据是「随物理时间（不是 block）变化的状态」——比如某个地址在某个时刻的余额快照、某个 token 在某分钟的喂价。这种数据用 `TimeTable`，**时间桶固定 60 秒**。

关键特性：**读和写都按"向后取整到整分钟、秒归零"对齐**。也就是说不管你传 `17:04:35` 还是 `17:04:59`，SDK 都会自动归到 `17:05:00` 这个桶。所以读写口径永远一致。

**示例代码**

```python
from blockdb import TimeTable
from blockdb.time_table import align_time_at   # 时间桶对齐工具，方便预览

t = TimeTable("time_table_demo")

# 1) 写：往某个时间桶批量 upsert
#    这里传 "17:04:35"，SDK 内部自动归到 "17:05:00" 桶
job_id = t.upsert_time_rows(
    "2026-05-18 17:04:35",
    [
        {"id": "0xabc...", "value": 123.456},
        {"id": "0xdef...", "value": 789.012},
    ],
    sync=True,   # True = 等服务端确认写入完成；False = fire-and-forget
)

# 2) 读：查 row 在该时间桶时的状态（读也按同样规则对齐）
row = t.get_value("0xabc...", "2026-05-18 17:04:40")
print(row)
# -> {"id": "0xabc...", "value": 123.456, "time_at": "2026-05-18 17:05:00"}

# 3) 想提前确认会落到哪个桶？用 align_time_at 检查
print(align_time_at("2026-05-18 17:04:35"))   # -> "2026-05-18 17:05:00"
print(align_time_at("2026-05-18 17:04:00"))   # -> "2026-05-18 17:04:00"（已对齐，不进位）
print(align_time_at("2026-05-18 17:04:59"))   # -> "2026-05-18 17:05:00"
```

**最佳实践提示**

- `time_at` 接受字符串（`YYYY-MM-DD HH:MM[:SS]` 或带 `T` 分隔）或 `datetime`。
- 如果你的业务时间戳来自 pandas（`pd.Timestamp`），先 `.to_pydatetime()` 一下再传。
- 不要自己手动 `floor("1min")` 后再传——SDK 自带向后取整，重复对齐反而可能错位。
- TimeTable 表结构固定为 `{id, time_at, value}`，写入行里若带 `time_at` 会被服务端忽略。

---

## 🛠️ 高阶参数与性能调优

### 写入：`sync=True` vs `sync=False`

`upsert_rows` / `upsert_block` / `upsert_time_rows` / `delete_rows` 都有 `sync` 参数：

| 模式 | 行为 | 适用场景 | 性能 |
|------|------|----------|------|
| `sync=True` | 等服务端确认写入完成再返回 | 强一致性场景：写完立刻要读，或后面有依赖步骤 | 慢（多一次 round-trip） |
| `sync=False` | fire-and-forget，立即拿 `job_id` 返回 | 大批量回填 / 离线批写入 | 快（吞吐高，写入异步落盘） |

**建议默认**：交互式分析 / 单测 / 关键路径 → `sync=True`；批量回填几十万行 → `sync=False`，全部塞完再做一次小请求确认。

### 查询：`scan` vs `scan_iter`

| 方法 | 行为 | 内存 | 选什么 |
|------|------|------|--------|
| `scan(sql)` | 把 stream 一次性吃完，返回 `list[dict]` | 与结果集行数成正比，**全部驻内存** | 结果 ≤ 几万行 |
| `scan_iter(sql)` | 返回 generator，逐行 `yield` | O(1)，与结果集大小无关 | 大表 / 不确定多大 / 流式处理 |

**经验值**：

- 结果 < 10k 行 → `scan`，省心。
- 结果 > 10k 行，或你不知道有多大 → `scan_iter` 包一层 `for` 循环。
- 处理完每一批就丢弃，**不要把 generator 用 `list(...)` 强转**，那等于退化成 `scan`。

```python
# ✅ 正确：内存稳定
for row in t.scan_iter(sql):
    process(row)

# ❌ 错误：等于 scan，大表会 OOM
rows = list(t.scan_iter(sql))
```

### 读取：批量 vs 单行

需要查 N 个主键时，**永远用 `batch_get_rows([...])`**，不要 for 循环里调 `get_row`——前者一次 RPC，后者 N 次 RPC。

```python
from blockdb import Table
events = Table("demo.event_log")

# ✅ 一次 RPC
rows = events.batch_get_rows(ids)

# ❌ N 次 RPC，N=1000 时延会爆炸
rows = [events.get_row(i) for i in ids]
```

---

## 🧪 Debug 模式（写入预演 / 不落库）

开发调试时，最怕的是脏数据被误写到表里。`debug` 模式给所有**写入操作**加一道开关：

> **开启后，4 类写入函数（`upsert_rows` / `upsert_block` / `upsert_time_rows` / `delete_rows`）不会真正落库**，
> 而是把这次写入的"会写什么"序列化成一行 JSON，转发给日志系统展示（日志系统开发中）。
>
> 读操作完全不受影响，照常走真实 RPC。

### 怎么开

两种方式，**显式调用优先于环境变量**：

```python
# 方式 A：环境变量（推荐，整条链路统一）
# export BLOCKDB_DEBUG=1     # 1 / true / yes / on 都行
```

```python
# 方式 B：运行时切换
from blockdb._grpc_client import debug
debug.set_debug(True)      # 开启
debug.set_debug(False)     # 关闭
```

### 行为

开启后调用任意写入方法，行为变成：

```python
from blockdb import Table
events = Table("demo.event_log")

job_id = events.upsert_rows([{"id": "evt_001", "name": "login"}])
# job_id == "debug-job"
# 真实表里不会出现这行数据
# 写入意图（table_id / 操作类型 / 行数 / 前 10 行预览）被转发给日志系统展示
```

### 适用场景

- **数据清洗联调期**：脚本反复跑，不想把脏数据写进表。
- **新写入逻辑上线前自检**：先在 debug 模式下跑一遍 prod 数据，肉眼检查日志里"会写入什么"。
- **demo / 教学**：让新同学跑示例脚本不污染共享表。

> 💡 注意：debug 模式**只影响写**，读写混合的脚本读操作仍是真实数据。
> 上线前请务必关掉 `BLOCKDB_DEBUG`，否则 prod 写入会全部丢进日志而不落库。

---

## 💡 反馈通道

本 SDK 目前处于快速迭代期。各位数据组的同学在具体的数据开发链路上，如果遇到任何"用得不爽、接口不符合 Python 习惯、报错信息难懂"的地方，请随时在 开发体验汇总群 反馈！

---

## 📖 更多文档

- **[完整 API 字典 → `docs/api_reference.md`](docs/api_reference.md)**：每个方法的签名、入参、返回值、示例值。
- `docs/blockdb_proto_full.md` —— 服务端 proto 全集（一般用不到）。
- `docs/timetable/timetable.md` —— TimeTable 设计文档。
