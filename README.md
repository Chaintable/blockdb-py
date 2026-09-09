# blockdb-py

> ChainTable blockDB Python SDK —— **数据层**。
> 给数据组的快速上手 + 场景指南。
> 想看完整 API 字典？跳转 [`docs/api_reference.md`](docs/api_reference.md)。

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
> 每张 L2 表底下都有一组 L1 行级映射子表，所以 `Table` 类**也能**用来读这些子表（例如 `Table(f"{l2_name}._height")` 看已处理的高度区间）。
> 所有"查"方法都返回 `dict` / `list[dict]`，可直接喂给 pandas。

---

## 🌐 环境与 Endpoint 配置

SDK **默认连生产环境**，零配置即可用。需要连 dev/test 时，设一个环境变量即可：

```bash
export BLOCKDB_ENV=dev        # 只切 blockdb-py
# 或
export CHAINTABLE_ENV=dev     # 共享变量：blockx-py / blockdb-py 一起切（本包专属 BLOCKDB_ENV 优先）
```

- 取值不分大小写：`prod` / `production` → 生产（默认）；`dev` / `test` / `testing` / `staging` → dev/test。
- 不设置即生产；给到无法识别的值会直接报错，不会静默连错环境。
- 生产各服务 endpoint 已内置为默认值，无需手动配置。

endpoint 解析优先级（高 → 低）：

1. 显式参数 `endpoint`
2. 单服务覆盖 `BLOCKDB_<KIND>_ENDPOINT`（如 `BLOCKDB_TABLE_READ_ENDPOINT`，临时调试用）
3. `BLOCKDB_ENV` / `CHAINTABLE_ENV` 选定环境的默认 ELB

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
from blockdb import BlockTable, Aligned, Subscribe   # Subscribe = L2 区块订阅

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

- `Subscribe` 内部有重连机制：**不管是报错断开还是服务端把 stream 正常收尾**（空闲超时 / 重启 / rebalance 都会），都会退避重连并带上最新游标；`listen()` 是长驻的，只有你 `close()` 或关掉生成器才结束。**直接 `for ... in aligned.listen():` 即可**，不需要自己写 try/except 重试。
  - 要从别的线程叫停（比如主线程正卡在等事件、想切去补历史），调 `sub.close()`。
  - 重连会带游标，断流期间的事件由服务端回放补上。但**服务端回放窗口只有 1 小时**，游标更老会被直接拒（`INVALID_ARGUMENT: start_timestamp exceeds max look back time`），所以重连前会把游标夹到 30 分钟以内——**断流超过半小时的那部分块会漏**，要求不漏就得自己按高度补洞（`pipe.backfill(...)`）。
- 想从某个时间点起订，`start_at` 时间串和 epoch 秒都收，不用自己换算：
  ```python
  Subscribe(tables=[trace], start_at="2026-08-17T00:00:00Z")   # RFC3339，也可 +08:00
  Subscribe(tables=[trace], start_at=1786924800)               # epoch 秒
  ```
  不带时区的串按 UTC 理解。不传 = 从最新开始。注意回放窗口只有 1 小时，起点更老会被服务端拒。
- 不需要多表对齐？只订阅一张表就好：
  ```python
  for table_id, block in Subscribe(tables=[trace]).listen():
      ...
  ```
- 依赖表如果漏处理了中间块（含空块没提交），"共识高度"会停在 gap 前——这就是 `Aligned` 想要的语义：**没全 ready 的高度坚决不放行**。所以驱动侧要保证每个块都提交 task（空块提交空 task 推进 watermark）。

---

### 场景 2.3 — 时序状态查询与写入（TimeTable）

**场景描述**
有些数据是「随物理时间（不是 block）变化的状态」——比如某个地址在某个时刻的余额快照、某个 token 在某分钟的喂价。这种数据用 `TimeTable`。

关键特性：**时间点想传几点就传几点，不用自己取整**。分桶完全由服务端负责——桶的粗细按数据年龄走（3 天内分钟桶 / 100 天内小时桶 / 更早天桶），读写共用同一套规则，所以口径天然一致。

**示例代码**

```python
from blockdb import TimeTable

t = TimeTable("time_table_demo")

# 1) 写：把这一批 row 写在某个时刻上（原样传，SDK 不做任何取整）
job_id = t.upsert_time_rows(
    "2026-05-18 17:04:35",
    [
        {"id": "0xabc...", "value": 123.456},
        {"id": "0xdef...", "value": 789.012},
    ],
    sync=True,   # True = 等服务端确认写入完成；False = fire-and-forget
)

# 2) 读：查 row 在某个时刻的状态（同样原样传，由服务端定位到对应的桶）
row = t.get_value("0xabc...", "2026-05-18 17:04:40")
print(row)
# -> {"id": "0xabc...", "value": 123.456, "time_at": "2026-05-18T17:05:00Z"}
#    读回来的 time_at 是服务端落桶后的值，RFC3339 字符串（TIMESTAMP 列统一直面字符串），
#    可以直接再喂给 get_value / upsert_time_rows。
```

**最佳实践提示**

- `time_at` 接受字符串（`YYYY-MM-DD HH:MM[:SS]`、带 `T` 分隔、或 RFC3339 `2026-05-18T17:04:35Z` / `+08:00`）或 `datetime`；SDK 只做格式归一（统一转成 UTC 的 RFC3339 再发出去），**不改动时刻本身**。带时区的按 UTC 折算；不带时区的按 UTC 理解。
- 如果你的业务时间戳来自 pandas（`pd.Timestamp`），先 `.to_pydatetime()` 一下再传。
- **不要自己 `floor("1min")` / `ceil("1min")` 之后再传**：服务端在同一个桶里留的是**对齐前 `time_at` 最大**的那个点；你先取整，落到同一个桶的几次写就变成同一个时刻，谁胜出不再由真实先后决定。
- TimeTable 表结构固定为 `{id, time_at, value}`。`upsert_time_rows` 的**行里**若带 `time_at` 会被服务端忽略（时刻由方法参数 `time_at` 决定）；要让每行自带时间、一次写跨时间段的数据（回填），用 `batch_upsert_time_rows`。

---

## 🛠️ 高阶参数与性能调优

### 写入：`sync=True` vs `sync=False`

`upsert_rows` / `upsert_block` / `upsert_time_rows` / `delete_rows` 都有 `sync` 参数：

| 模式 | 行为 | 适用场景 | 性能 |
|------|------|----------|------|
| `sync=True` | 等服务端确认写入完成再返回 | 强一致性场景：写完立刻要读，或后面有依赖步骤 | 慢（多一次 round-trip） |
| `sync=False` | fire-and-forget，立即拿 `job_id` 返回 | 大批量回填 / 离线批写入 | 快（吞吐高，写入异步落盘） |

**建议默认**：交互式分析 / 单测 / 关键路径 → `sync=True`；批量回填几十万行 → `sync=False`，全部塞完再做一次小请求确认。

### 写入：条件 upsert（`condition`）

`upsert_rows` / `upsert_block` 都支持 `condition=(列名, mode)`，`mode ∈ {"if_smaller", "if_larger"}`：

| mode | 语义 |
|------|------|
| `"if_larger"` | 行已存在时，**仅当新值的该列比库里大**才更新（典型：只增不减的高度 / 累计余额） |
| `"if_smaller"` | 行已存在时，**仅当新值的该列比库里小**才更新（典型：取最小值 / 最早时间戳） |

- 行**不存在**时照常插入，不受 condition 影响——condition 只约束「已存在行的更新」。
- 该列**不能是主键 `id`**；整批共用同一 `condition`（服务端按请求级生效，而非逐行）。

```python
# 记录地址首次收到该 token 的时间：只保留更早的 time_at，
# 乱序 / 重放写入下天然幂等（晚到的更大时间戳不会覆盖）
address_token_received.upsert_rows(
    [{"id": "xxx", "time_at": 12345}],
    condition=("time_at", "if_smaller"),
)
```

### 写入：行太多塞不进 gRPC —— batch write（走 S3）

行数多到单个 gRPC 消息装不下时，改用 batch 版本：SDK 把行序列化成一个对象、用服务端签的
presigned URL **直传 S3**，再通知服务端异步导入，返回 `job_id`。

| 普通写 | batch 版 |
|---|---|
| `Table.upsert_rows(rows)` | `Table.batch_upsert_rows(rows, condition=None, update_columns=None)` |
| —（整 bundle 只剩 batch 这一条路，逐块写用 `upsert_block`） | `BlockTable.batch_upsert_block_bundle(bundle, rows)` |
| `TimeTable.upsert_time_rows(time_at, rows)` | `TimeTable.batch_upsert_time_rows(rows)` |

- **异步**：方法返回只代表「传完 + 提交了」，不代表数据已落库。状态查 `<表名>._write` 表
  （`status` ∈ prepared / submitted / running / succeed / failed / cancelled / expired）；
  普通表的 `_write` 还有 `error_message` 列。反悔用 `cancel_batch_write_job(job_id)`。
- **前提**：目标表要有服务端建好的 `<表名>._write` 表（建表时一起建）。
- **上传直连 S3**，不经 proxy，单个对象上限 5 GiB，超了自己拆多个 job。

```python
t = Table("demo.balances")

# 最简：整行覆盖（服务端按第一行推断要更新的列）
job_id = t.batch_upsert_rows(rows)

# 只更新某几列 + 条件写：注意 rows 里也只能带这些列，多带一列 job 会 failed
job_id = t.batch_upsert_rows(
    [{"id": h, "amount": 50} for h in ids],
    condition=("amount", "if_larger"),
    update_columns=["amount"],
)
```

> ⚠️ 几个容易踩的坑：
> - **`HASH` / `TXID` 这类列必须是合法的 32 位 hex**（服务端二进制存储，校验严格）；也因为存的是二进制，`WHERE id IN ('<hex>')` 这种字符串比较查不出来。
> - **区块表**（`batch_upsert_block_bundle`）每行还要自带 `block_id` + `block_timestamp`，服务端不按 `block_height` 补。
> - **时间表**（`batch_upsert_time_rows`）每行**只能**有 `id` / `time_at` / `value` 三个字段；和其它时间表接口一样，行内 `time_at` 原样发出、**SDK 不取整**——桶由服务端按数据年龄决定（3 天内分钟 / 100 天内小时 / 更早天），同桶只留 `time_at` 最大的那个点。回填老数据前先看 [API 手册那一节](docs/api_reference.md#timetablebatch_upsert_time_rowsrows)。
> - 时间表单个 job 建议 **100 万点**（服务端是全量进内存的），而且要**按 id 边界拆**——同一个 id 的点别跨 job。

```python
# 时间表回填：每行自带 time_at，一次调用可以覆盖任意时间跨度
job_id = TimeTable("demo.prices").batch_upsert_time_rows([
    {"id": "0xabc", "time_at": "2026-08-27T10:00:00Z", "value": 100.0},
    {"id": "0xabc", "time_at": "2026-08-27T10:01:00Z", "value": 100.8},
])
```

### 查询：`scan` vs `scan_iter`

| 方法 | 行为 | 内存 | 选什么 |
|------|------|------|--------|
| `scan(sql)` | 把 stream 一次性吃完，返回 `list[dict]` | 与结果集行数成正比，**全部驻内存** | 结果 ≤ 几万行 |
| `scan_iter(sql)` | 返回 generator，逐行 `yield` | O(1)，与结果集大小无关 | 大表 / 不确定多大 / 流式处理 |

**经验值**：

- 结果 < 10k 行 → `scan`，省心。
- 结果 > 10k 行，或你不知道有多大 → `scan_iter` 包一层 `for` 循环。
- 处理完每一批就丢弃，**不要把 generator 用 `list(...)` 强转**，那等于退化成 `scan`。
- **SQL 不能写分号 `;`**：一次只能执行一条语句，不支持多 SQL 拼接，去掉结尾分号即可。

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

### 限流：每个 instance 每秒 100 次批量调用

proxy 给这几个"一次搬一批数据"的接口装了个闸门，**每个 instance 每秒放行 100 次**，超了当场拒：

`upsert_rows` / `upsert_block` / `upsert_time_rows` / `batch_get_rows`，以及 batch write 三步里的第一步（`batch_upsert_rows` 等内部会调）。

**你不用管**。被拒的调用根本没走到 blockDB（没写进去、也没建 job），SDK 会自己等一下重来，所以：

- 你的代码不会看到报错，只会觉得"跑得比我发得慢"——这就是闸门在起作用，数据一行不会丢；
- 闸门是每 10ms 放一个名额，所以两个线程前后脚发就可能撞上，**属于正常现象，不是出错**；
- 等超过 5 秒还没过去，会往 stderr 打一行提示，免得看起来像卡死。

真要调，只有两个方向：

```python
# 1) 少发几次、每次多带点行（最有效）
t.upsert_rows(rows)            # ✅ 一次 500 行
for r in rows: t.upsert_rows([r])   # ❌ 500 次调用，全在抢名额

# 2) 等不起就把等待上限调小（默认 300 秒，设 0 = 一直等）
#    超时后原样抛出 FAILED_PRECONDITION: rate limit exceeded
# export BLOCKDB_RATE_LIMIT_WAIT_S=60
```

> 注意跟**账号级限流**不是一回事：那个报 `RESOURCE_EXHAUSTED` + `throttled for ...`，按账号跨 instance 算、跟付费挂钩；这个只是本 instance 的瞬时速率闸门，毫秒级就放开。

---

## 🧪 Debug 模式（写入预演 / 不落库）

开发调试时，最怕的是脏数据被误写到表里。`debug` 模式给所有**写入操作**加一道开关：

> **开启后，7 个写入函数（`upsert_rows` / `batch_upsert_rows` / `upsert_block` / `batch_upsert_block_bundle` / `upsert_time_rows` / `batch_upsert_time_rows` / `delete_rows`）不会真正落库**，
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

## 📚 附录：BlockDB 概念速查

> 看不懂上面的 L1 / L2 / BlockTable / TimeTable 在说什么？这一节把核心概念一次讲清，供随时回来查。

### BlockDB 是什么

BlockDB 是 ChainTable 专为链上数据设计的**逻辑多模型数据库**，同时**就是在线库**（不再需要先离线 ETL 再导出）。它解决链上数据三大痛点：**状态难追溯**、**事件难同步**（跨区块有处理顺序要求）、**链路太长**（要自建 ETL 队列）。对用户**只暴露 SDK API，不暴露 SQL**。

### 两层架构（L1/L2 = Online/Onchain）

| 层 | 别名 | SDK 类 | 职责 |
|----|------|--------|------|
| **L1** | Online / 存储层 | `Table` | 普通在线表，高吞吐读写。既存非链上业务数据，也作为 L2 表的物理存储底座。 |
| **L2** | Onchain / 业务抽象层 | `BlockTable` / `TimeTable` | 为链上数据定制的逻辑表，感知 `blockHeight` / `blockId` / 分叉(reorg) / 共识高度。**本身不存数据**。 |

> 「L1/L2」与设计文档里的「Online/Onchain」是同一套东西的新旧叫法。

### 影子表机制（L2 → L1 自动映射）

建一张 L2 表时，BlockDB 自动在 L1 创建多张协作的普通表：

| L2 类型 | L1 映射表 |
|---|---|
| **Block State 表**（state，随高度更新、保留历史快照） | 主表（最新值）、`_archive`（历史高度值）、`_height`（处理进度/共识高度） |
| **Block Event 表**（event，发生即不可变、只追加） | 主表（原始事件）、`_height`。**不维护 `_archive`** |
| **TimeTable** | 主表（latest）、`_archive`（历史，复合主键 `(id,time_at)`） |

> ⚠️ 子表名是**下划线**前缀：`<l2_name>._archive` / `<l2_name>._height`。
> **双重操作**：既能用 L2 语义 API（按区块原子写、按区块/时刻读），也能用 `Table(...)` 绕到底层影子表做行级访问（通常只读，如查 `_height`）。

### BlockTable —— 区块维度

按**区块高度**变化。读取自动注入 `height <= 目标高度`，保证不穿越共识。
- `get_event` / `get_state`：以 block 为锚点（None=最新）查事件 / 状态快照。
- `get_block_rows(block)`：取某高度整块所有行。
- `get_consensus_height()`：这张表的共识高度（从 `start_height` 起每块都处理完了的那个高度）。服务端算，答 `0` = 还没共识。
- `upsert_block(block, rows)`：按区块**原子**写入。
- `batch_upsert_block_bundle(bundle, rows)`：按 `bundle`（`int64` 高度区间标识）**原子**写入一批行，不携带单个 `Block` 元信息。行数据**不走 gRPC**——SDK 直传 S3（服务端签的 presigned url），再通知服务端异步导入，返回 `job_id`。反悔用 `cancel_batch_write_job(job_id)`。前提是目标表已有服务端建好的 `<表名>._write` 表。（旧的走 gRPC 的 `upsert_block_bundle` 服务端已下线，SDK 也已删除。）
- **行格式要求**（详见「写入：行太多塞不进 gRPC」一节）：每行自带 `block_height` + `block_id` + `block_timestamp`（服务端不按高度自动补，块元信息可从 `chain.block.<链>` 查），`HASH` / `TXID` 这类列必须是合法的 32 位 hex（服务端二进制存储，校验严格）。不满足会让 job 变 `failed`，且 `_write` 表里不记原因。
- `Block` = `{id, height, timestamp}`，是 L2 对外数据单位。

### 事件订阅 —— "虚拟智能合约"范式

每次写区块成功，BlockDB 自动产出 **BlockWriteEvent**（含表名、Block 信息、Data Hash）。`Subscribe.listen()` 是无限生成器、断连自动重连，逐个 yield `(table_id, Block)`，实现"生产→通知→消费"闭环——业务代码像虚拟合约一样跟着区块心跳运行，还能从已建模的主题表起订，把链路变成表到表的 ETL 流水线。

### Aligned —— 多表高度对齐

状态机：trigger 表（`loose_align`）全部在高度 H ready **且** 每个 depends 表（`strict_align`）共识高度 ≥ H 才放行该 H 的 Block，每个高度只 yield 一次。**共识高度**直接问服务端（`BlockTable.get_consensus_height()` / `GetConsensusHeight` rpc），SDK 不再自己扫 `_height` 区间表；服务端答 0 = 还没共识（没处理过，或覆盖没从 `start_height` 起）。

### TimeTable —— 物理时间维度

按**物理时间**变化的状态序列。读写都传原始时刻，分桶由服务端做（SDK 不取整），桶的粗细按数据年龄走：3 天内 1min、100 天内 1h、更早 1d；同一个桶里只留对齐前 `time_at` 最大的那个点，相邻点变化 <0.1% 不重复记录。表结构固定 `{id, time_at, value}`。

### Reorg 免维护

链重组对用户透明：BlockDB 自动撤销失效区块的数据更改，多表写入原子化，无需自己处理一致性。

> 💡 **scan 的 SQL 不允许写分号 `;`**——一次只能执行一条 SQL，不支持多语句拼接。`scan` / `scan_iter` 传入的语句去掉结尾分号即可。

