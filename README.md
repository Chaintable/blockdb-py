# blockdb-py

> ChainTable blockDB Python SDK —— **数据层**。
> 给数据组的快速上手 + 场景指南。
> 每个公开方法的完整说明见其 docstring（`help(NormalTable.write)`）。

---

## 🚀 3 分钟快速上手 (Quick Start)

最常见的动作是：拿到一张表，按主键查一行。

```python
from blockdb import NormalTable

# 1) 构造一个指向具体 table_id 的普通表实例
#    table_id 就是数据组日常用的表名，比如 "demo.event_log"
events = NormalTable("demo.event_log")

# 2) 按业务主键快速读取单行；不存在返回 None
row = events.get("evt_001")
print(f"Row data: {row}")

# 3) 批量读取多个主键：返回长度与入参一致、顺序一一对应，没查到的位置是 None
ids = ["evt_001", "evt_002", "evt_003"]
for rid, r in zip(ids, events.get_many(ids)):
    print(rid, r)

# 4) 想直接得到 pandas DataFrame 做后续清洗？去掉没查到的 None 就行
import pandas as pd
df = pd.DataFrame([r for r in events.get_many(ids) if r is not None])
```

> 💡 四种表，两层：
>
> - **L1**（`NormalTable`）—— 纯行级表，按主键读写。
> - **L2**（`EventTable` / `StateTable` / `TimeTable`）—— BlockDB 为**链上数据**定制的业务抽象层，常见命名是 `chain.event.eth` / `chain.trace.eth` / `token.token_transfer.eth` 这种。
>   区块表按类型分成两个类：`EventTable`（事件，发生即不可变）和 `StateTable`（状态，随高度变化）；建表时定的是哪种就用哪个类，用错服务端会明确报错。
>
> 每张 L2 表底下都有一组 L1 行级映射子表，所以 `NormalTable` 类**也能**用来读这些子表（例如 `NormalTable(f"{l2_name}._height")` 看已处理的高度区间）。
> 所有"查"方法都返回 `dict` / `list[dict]`，可直接喂给 pandas。

> 💡 四种表的读接口是同一套：`get(id)` 查一个，`get_many(ids)` 查一批。
> 区块 / 时刻这类"读哪个时间点"的锚点绑在**表对象**上，不在每次调用里重复传：
>
> ```python
> EventTable(table_id)             # 读最新（每次读取时的最新）
> EventTable(table_id, block_id)   # 读该区块那一刻
> StateTable(table_id, block_id)
> TimeTable(table_id, time_at)
> ```

---

## 🌐 连接配置

所有请求都经 UDS 走 notebook 执行引擎的 proxy：`sdk --UDS--> proxy --TCP--> blockDB`。
唯一必须的配置是 socket 路径：

```bash
export PROXY_SOCKET_PATH=/tmp/chaintable-proxy.sock
```

- 在 notebook / function 运行时里由平台自动注入；本地调试自己起 proxy 再指过去。
- **没设会直接 `RuntimeError`**，不会静默降级。连哪个环境由 proxy 决定，SDK 这边不选环境。
- 直连 ELB 已经不支持：老的 `BLOCKDB_ENV` / `CHAINTABLE_ENV` / `BLOCKDB_<KIND>_ENDPOINT` 都不再被读取。

其它可选环境变量：

| 变量 | 作用 |
|------|------|
| `BLOCKDB_RPC_TIMEOUT_S` | 单次请求（非流式）的默认超时，默认 300 秒，`0` = 不设超时 |
| `BLOCKDB_RATE_LIMIT_WAIT_S` / `BLOCKDB_WRITE_QUEUE_WAIT_S` | 被限流 / 写队列积压时 SDK 最多等多久，见下文「写太快会怎样」 |
| `BLOCKDB_DEBUG=1` | 调试模式：写入不落库，见下文「Debug 模式」 |
| `BLOCKDB_CLIENT_MODE=mock` | 离线 mock，不连任何服务 |

---

## 💡 核心数据业务场景 Cookbook

### 场景 2.1 — 大表流式条件过滤（SQL `WHERE` 替代方案）

**场景描述**
日常分析里，你可能需要从一张 L1 表里捞「`created_at >= 1700000000`，且事件名是 `login` 或 `signup`」的所有行。SDK 提供两种姿势：

- 条件简单、结果数可控 → `query(...)` 一次性拿回 list（手写 SQL 条件用 `find(...)`）。
- 表很大、结果可能上百万行 → `scan_iter(...)` 流式逐行 yield，**绝不会把全表压进内存**。

**示例代码**

```python
from blockdb import NormalTable, C

events = NormalTable("demo.event_log")

# 用 C 拼条件，条件本身不发请求
# 等价 SQL: WHERE created_at >= 1700000000 AND name IN ('login', 'signup')
q = events.filter(
    (C.created_at >= 1700000000)
    & C.name.in_(["login", "signup"])
)

# 姿势 A：结果小（< 几万行），一次性拿
hits = q.query(order_by="created_at asc", limit=200)
print(f"got {len(hits)} rows")

# 姿势 B：结果大（几百万行），流式逐行处理；内存稳定 O(1)
import pandas as pd

def gen():
    for row in events.filter(C.name == "login").scan_iter():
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

- `C.<列名> <op> value` 拼出来的表达式支持 `&`（AND）、`|`（OR）、`~`（NOT），`C.<列名>.in_([...])` 对应 `IN (...)`。列名跟 Python 关键字或属性撞了就写 `C["from"]`。
- **一定用 `&` `|` `~`，不要用 `and` `or` `not`**：Python 没法重载这三个关键字，`(C.a == 1) and (C.b == 2)` 会静默只剩后半个条件。SDK 会直接报错而不是让它悄悄生效。另外 `&` 的优先级比 `==` 高，每个比较都要自己带括号。
- **`query` 和 `scan` 是两个服务，不是「要不要分页」的区别**：`query` 是在线读，支持 `offset` / `limit` / `order_by`，受每 instance 限流；`scan` 走 server-streaming，不支持排序和分页。
- 不加条件就是 `table.query(limit=...)`，`limit=0` 表示不限。
- 表大于 10w 行就**默认用 `scan_iter()`**——逐行 yield，内存占用与行数无关。
- 只要部分列就加 `.select(...)`：`events.filter(C.name == "login").select(C.id, C.created_at).scan_iter()`，也可以不带条件直接 `events.select(C.id).scan()`。列可以写 `C.xxx` 或字符串，再 `select` 一次是替换不是追加。**只对 `scan` / `scan_iter` 生效**；`query` 的在线读接口不支持挑列，加了 `select` 会打一行提醒、照常返回全部列。

---

### 场景 2.2 — 跨表 / 多表区块高度对齐订阅（L2 实时流）

**场景描述**
做实时分析时，常见需求是：
> 「`trace` 表每出一个 block 我要消费一次，但前提是 `token` 和 `addr` 这两张依赖表也已经把这个高度处理完了。」

直接订阅会拿到乱序的多表事件，逻辑很乱。`Subscribe` 自己就是这个状态机：

- **`tables`**：你真正想消费的事件源。一个高度要每张都写了才算数。
- **`requires`**：必须先 ready 的依赖表。Subscribe 会自动查它们的"共识高度"（已连续处理到哪），只有 **`tables` 在 H 上都 ready，且每个 `requires` 的共识高度 ≥ H** 时，才吐出这个高度的 `WorldStateReadyEvent`（`block_id` / `block_height` / `block_timestamp`）。每个块只吐一次；分叉时同一高度换了新块，会按新块再吐一次（见下）。

**示例代码**

```python
from blockdb import EventTable, Subscribe

trace = EventTable("chain.trace.eth")                # 我要消费的源
token = EventTable("token.token_transfer.eth")        # 依赖：token 必须已处理到该高度
addr  = EventTable("address.addresses.eth")           # 依赖：addr 必须已处理到该高度

sub = Subscribe(tables=trace, requires=[token, addr], lookback=100)

for event in sub.listen():          # WorldStateReadyEvent
    print(f"safe to consume trace @ height={event.block_height}, block_id={event.block_id}")
    # 此刻 trace / token / addr 在 event.block_height 都已经 ready
    rows = trace.get_block_rows(event.block_id)

sub.close()
```

**最佳实践提示**

- **`tables` 和 `requires` 都可以只给一张表**，不用包成列表；给表对象或表名字符串都行。一张表可以同时出现在两边（既触发、又必须跟上），只会订阅一次。
- **`lookback` 是区块数，含锚点块**：`lookback=100` 从 `链头-99` 开始，`0` = 只听新块。每张表按**自己那条链**的链头算，所以订不同链的表也是"各自的最近 N 块"。
- **⚠️ 回放窗口只有 1 小时，跟你写多少块无关**。eth 12 秒一块，所以 lookback 超过约 300 就会被服务端直接拒：
  ```
  lookback 5000 on table "chain.event.eth" reaches back to ... (16h55m ago),
  beyond the 1h0m0s subscribe.max_lookback
  ```
  你**自己传的** lookback 被拒，这个错**会抛给你**，SDK 不会偷偷降级成"只听新块"——你要的窗口拿不到，必须让你知道，要么调小 lookback，要么用 `pipe.backfill(...)` 补那一段。
  **没传 lookback**（用默认的 100）时不抛：慢链或刚停过的链上 100 块可能就超过 1 小时，SDK 会自动减少块数直到服务端接受（最少减到 0，即只听新块），并打一行 `[subscribe] the default lookback of 100 blocks ...` 日志说明实际回放多少块。更早的块不会回放，需要的话自己按高度补。
- `Subscribe` 内部有重连机制：**不管是报错断开还是服务端把 stream 正常收尾**（空闲超时 / 重启 / rebalance 都会），都会退避重连并带上最新游标；`listen()` 是长驻的，只有你 `close()` 或关掉生成器才结束。直接 `for event in sub.listen():` 即可，不需要自己写 try/except 重试。
  - 要从别的线程叫停（比如主线程正卡在等事件、想切去补历史），调 `sub.close()`。
  - 重连带的是**游标**（不是 lookback，那个只在第一次连接用）。断流期间的事件由服务端回放补上，但回放窗口同样只有 1 小时，游标更老会被拒，所以重连前会把它夹到 30 分钟以内——**断流超过半小时的那部分块会漏**，要求不漏就得自己按高度补洞。
- **底下这条流是乱序的、而且会重复**（prod 实测）：回放顺序可能是 352, 354, 353, 355；同一个块同样的 block_id 会隔几十秒再发一次。`listen()` 已经把这两件事吞掉了——同一个块只吐一次。要看原始事件用 `listen_events()`，它给 `(table_id, WorldStateReadyEvent, kind)`，不对齐、不去重。
- **分叉（reorg）时同一高度会再吐一次**：一个高度先吐了块 A，后来这个高度又来了别的块 B，说明链分叉、A 成了孤块。`listen()` 会按 B 再吐一次这个高度（并打一行 `[subscribe] height ... reorg` 日志），让下游按正主块重写、盖掉孤块那次写进去的行。链再切回 A（A → B → A）时同样按 A 再吐一次：以最后到的块为准。只有和这个高度上一次吐出的块相同才算重复（READABLE 之后的 COMMITTED、重发、重连重放），不吐。READABLE 和 COMMITTED 是服务端并行发出的，两种通知之间不保证先后（比如 A 可读 → B 可读 → A 落库 → B 落库），所以**以落库通知为准**：READABLE 只用来提前报这张表在这个高度上没见过的新块。已经报过的块迟到的 COMMITTED、落库之后才到的或重发的 READABLE，都不算切回。切回到之前落过库的块时，要等它的 COMMITTED 才吐（这种情况用不上早读）。注意"以落库通知为准"指的是**最后收到的** COMMITTED：服务端多个副本同时写同一高度时，COMMITTED 到达的先后不一定等于提交的先后，这种情况 SDK 分不出来，会停在最后收到 COMMITTED 的那个块上。多张 `tables` 时，以每张表最后报的块为准，所有表最后报的是同一个块才吐；某张表晚到的旧块通知（或重启后回放时它落后于别的表）只会让这个高度暂时等它，它报了新块就照常吐。
- **换过块的高度还要等 `requires` 也换成新块**：共识高度只说明 `requires` 表做到了哪个高度，不说明这个高度用的是哪个块。分叉后 `requires` 表一般还停在孤块的结果上（它自己的管道稍后才重算），共识高度却早就过了这个高度，不等的话下游读到的是孤块算出来的东西（线上 BSC 139368267：转账任务比 token 任务先跑了新块，查不到同块新建的 token，丢了两条 Transfer）。所以**只在换过块的高度**，除了共识高度，还要等每张 `requires` 表在这个高度最后一次落库通知里的块就是新块，才吐；这条落库通知到了就重新判断，不管共识高度涨没涨。落库通知本来就带块号，不多发请求；只出过一个块的高度判断和以前完全一样。最多等 60 秒（`REORG_REQUIRES_WAIT_S`，从其他条件都满足时算起），超时打一行警告、照以前的方式吐出去，不会卡住。等待时会打一行 `[subscribe] height ... holding it until ...` 日志。
- 依赖表如果漏处理了中间块（含空块没提交），"共识高度"会停在 gap 前——这就是 `requires` 想要的语义：**没全 ready 的高度坚决不放行**。所以驱动侧要保证每个块都提交 task（空块提交空 task 推进 watermark）。
- **`readiness`：什么时候算"这张表有这个高度了"**，默认 `RowsReady`（早读）：服务端在块落库前就会先通知一次"这块的行可以读了"。`listen()` 按**先到的那条**放行，所以比只等落库早——`chain.trace.eth` 上实测早 0.4~1.1 秒（块越大差越多）。要退回只看落库事件，传 `readiness=Committed`：
  ```python
  from blockdb import Subscribe, Committed, RowsReady   # 也可以 from blockdb import Readiness，写 Readiness.Committed
  sub = Subscribe(tables=[t1, t2], requires=None, lookback=100, readiness=Committed)
  ```

  **早读不放宽 join**：`requires` 表的共识高度仍然只由落库事件推动，所以一个高度还是要等每张 `requires` 都跟上了才吐出来。早读只让"这张表有这个高度了"（Check A）提前成立。
  ```python
  sub = Subscribe(tables=trace)
  seen = set()
  for table_id, event, kind in sub.listen_events():   # kind: Subscribe.READABLE / Subscribe.COMMITTED
      if event.block_height in seen:
          continue
      seen.add(event.block_height)
      rows = trace.get_block_rows(event.block_id)
  ```
  两个坑：**别只听 READABLE**（超大 trace 块不进缓存、只有 COMMITTED，只听 READABLE 会静默漏掉最大的那批块），**别在事件层按区块去重**（COMMITTED 还负责推共识高度，吞掉它会让水位卡死、下游全停）。用 `listen()` 就不用操心这两条。
- **某张 `tables` 远远落后时，`listen()` 会丢高度**：一个高度要等所有 `tables` 都到齐才吐，凑不齐的先压在内存里。压着的量有上限（约 30 万个，`sub.backlog()["held_max"]`），超了、或者某个高度明显永远凑不齐（等了 5 分钟），就不再等它，记成区间。`sub.backlog()` 看现在压了多少、丢了多少，`sub.take_dropped()` 取走丢掉的高度区间 `[(lo, hi), ...]`，等落后的表追上后自己按高度补。因为压满而丢高度时，如果你从没调过这两个方法，`listen()` 会往 stderr 打一行警告（立刻打一次，之后还在丢就每 10 分钟一次）；调过就认为你自己在管，不再打。用 `Pipeline.update` 的话这件事它自己处理。
- **`get_block_rows` 的 `None` 和 `[]` 不是一回事**：`[]` = 这块处理过、确实没产出；`None` = 还没有答案（链上没这块，或这张表还没处理到）。当成一样会把"还没做"读成"做完了是空的"。

---

### 场景 2.3 — 时序状态查询与写入（TimeTable）

**场景描述**
有些数据是「随物理时间（不是 block）变化的状态」——比如某个地址在某个时刻的余额快照、某个 token 在某分钟的喂价。这种数据用 `TimeTable`。

关键特性：**时间点想传几点就传几点，不用自己取整**。分桶完全由服务端负责——桶的粗细按数据年龄走（3 天内分钟桶 / 100 天内小时桶 / 更早天桶），读写共用同一套规则，所以口径天然一致。

**示例代码**

```python
from blockdb import TimeTable

# 1) 写：把这一批 row 写在某个时刻上（原样传，SDK 不做任何取整）
t = TimeTable("time_table_demo")
t.write(
    [
        {"id": "0xabc...", "value": 123.456},
        {"id": "0xdef...", "value": 789.012},
    ],
    "2026-05-18 17:04:35",
)

# 2) 读：时刻绑在表对象上，读的时候只传 id
at = TimeTable("time_table_demo", "2026-05-18 17:04:40")
row = at.get("0xabc...")
print(row)
# -> {"id": "0xabc...", "value": 123.456, "time_at": "2026-05-18T17:05:00Z"}
#    读回来的 time_at 是服务端落桶后的值，RFC3339 字符串（TIMESTAMP 列统一直面字符串），
#    可以直接再喂给 TimeTable(..., time_at) / write(...)。
```

**最佳实践提示**

- `time_at` 接受字符串（`YYYY-MM-DD HH:MM[:SS]`、带 `T` 分隔、或 RFC3339 `2026-05-18T17:04:35Z` / `+08:00`）或 `datetime`；SDK 只做格式归一（统一转成 UTC 的 RFC3339 再发出去），**不改动时刻本身**。带时区的按 UTC 折算；不带时区的按 UTC 理解。
- 如果你的业务时间戳来自 pandas（`pd.Timestamp`），先 `.to_pydatetime()` 一下再传。
- **不要自己 `floor("1min")` / `ceil("1min")` 之后再传**：服务端在同一个桶里留的是**对齐前 `time_at` 最大**的那个点；你先取整，落到同一个桶的几次写就变成同一个时刻，谁胜出不再由真实先后决定。
- TimeTable 表结构固定为 `{id, time_at, value}`。`write` 的**行里**若带 `time_at` 会被服务端忽略（时刻由方法参数 `time_at` 决定）；要让每行自带时间、一次写跨时间段的数据（回填），用 `batch_write`。

---

### 场景 2.4 — 按已支持的链循环（链注册表）

**场景描述**
同一套逻辑要在每条链上各跑一份（每条链一个 Pipeline、每条链查一次共识高度……）。支持哪些链、每条链的四张基础表叫什么，由 BlockDB 的链注册表统一登记，脚本里不用自己维护链列表。

**示例代码**

```python
from blockdb import EventTable, get_chain, list_chains

for chain in list_chains():          # 默认只列在用（ready）的链，按 id 排序
    print(chain["id"], EventTable(chain["trace_tid"]).get_consensus_height())

get_chain("eth")
# -> {"id": "eth", "block_tid": "chain.block.eth", "tx_tid": "chain.tx.eth",
#     "trace_tid": "chain.trace.eth", "event_tid": "chain.event.eth", "state": "ready"}
```

**最佳实践提示**

- `list_chains(state)`：`"ready"`（默认）= 在用的链；`"building"` = 基础表还在建；`"deprecated"` = 已下线；`None` = 全部。
- 表名从返回值里取（`chain["trace_tid"]`），别自己拼 `chain.trace.<链>`：现在两者一样，但以注册表为准。
- `get_chain` 查一条没登记的链会报错（状态码 `NOT_FOUND`）。每次调用都实时读注册表，不缓存。

---

## 🛠️ 高阶参数与性能调优

### 写入：返回值与错误

四种表的写接口统一是这三个名字，返回 `True`：

| 表 | 在线写 | 批量写（走 S3） | 删除 |
|---|---|---|---|
| `NormalTable` | `write(rows, condition=None)` | `batch_write(rows, condition=None)` | `delete(row_ids)` |
| `EventTable` / `StateTable` | `write(rows, block_id)` | `batch_write(rows, bundle_id)` | 不支持 |
| `TimeTable` | `write(rows, time_at)` | `batch_write(rows)` | 不支持 |

- **出错一律抛异常**，不会返回 `False`——所以不用写 `if not t.write(...)` 这种判断，正常返回就是服务端已经收下了。
- **`batch_write` 的 `True` 只表示 job 提交成功，不表示数据已落库**：导入是服务端异步做的，结果不在这个返回值里。要看有没有真落库，去前端的任务页查。
- 写接口不再有 `sync` 参数，也不再返回 `job_id`。

### 写入：条件 upsert（`condition`）

`NormalTable.write` / `NormalTable.batch_write` 支持 `condition=(列名, mode)`，mode 用 SDK 常量，不要手写字符串：

| mode | 语义 |
|------|------|
| `IF_LARGER` | 行已存在时，**仅当新值的该列比库里大**才更新（典型：只增不减的高度 / 累计余额） |
| `IF_SMALLER` | 行已存在时，**仅当新值的该列比库里小**才更新（典型：取最小值 / 最早时间戳） |

- 行**不存在**时照常插入，不受 condition 影响——condition 只约束「已存在行的更新」。
- 该列**不能是主键 `id`**；整批共用同一 `condition`（服务端按请求级生效，而非逐行）。

```python
from blockdb import IF_SMALLER

# 记录地址首次收到该 token 的时间：只保留更早的 time_at，
# 乱序 / 重放写入下天然幂等（晚到的更大时间戳不会覆盖）
address_token_received.write(
    [{"id": "xxx", "time_at": 12345}],
    condition=("time_at", IF_SMALLER),
)
```

### 写入：行太多塞不进 gRPC —— batch write（走 S3）

行数多到单个 gRPC 消息装不下时，改用 `batch_write`：SDK 把行序列化成一个对象、用服务端签的
presigned URL **直传 S3**，再通知服务端异步导入。

- **异步**：方法返回只代表「传完 + 提交了」，不代表数据已落库。要看真实状态去前端的任务页查。
- **前提**：目标表要有服务端建好的 `<表名>._write` 表（建表时一起建）。
- **上传直连 S3**，不经 proxy，单个对象上限 5 GiB，超了自己拆多个 job。
- **一批里每行的字段必须完全一致**——服务端按**第一行**定要更新哪些列，后面任何一行字段对不上就整个 job 失败。SDK 在上传前也会挡一道，让你在调用现场就看到，而不是等传完、异步导入之后才发现。

```python
from blockdb import NormalTable, IF_LARGER

t = NormalTable("demo.balances")

# 整批同样的字段，服务端按第一行推断要更新的列
t.batch_write(rows)

# 条件写
t.batch_write(
    [{"id": h, "amount": 50} for h in ids],
    condition=("amount", IF_LARGER),
)
```

> ⚠️ 几个容易踩的坑：
> - **`HASH` / `TXID` 这类列必须是合法的 32 位 hex**（服务端二进制存储，校验严格）；也因为存的是二进制，`WHERE id IN ('<hex>')` 这种字符串比较查不出来。
> - **区块表**（`EventTable` / `StateTable` 的 `batch_write`）每行还要自带 `block_id` + `block_height` + `block_timestamp`：一个 bundle 跨一千个块，没有单一区块可以给服务端盖戳。逐块的 `write(rows, block_id)` 相反，三列都由服务端盖。
> - **时间表**（`TimeTable.batch_write`）每行**只能**有 `id` / `time_at` / `value` 三个字段；和其它时间表接口一样，行内 `time_at` 原样发出、**SDK 不取整**——桶由服务端按数据年龄决定（3 天内分钟 / 100 天内小时 / 更早天），同桶只留 `time_at` 最大的那个点。回填老数据前先看 `help(TimeTable.batch_write)`。
> - 时间表单个 job 建议 **100 万点**（服务端是全量进内存的），而且要**按 id 边界拆**——同一个 id 的点别跨 job。

```python
# 时间表回填：每行自带 time_at，一次调用可以覆盖任意时间跨度
TimeTable("demo.prices").batch_write([
    {"id": "0xabc", "time_at": "2026-08-27T10:00:00Z", "value": 100.0},
    {"id": "0xabc", "time_at": "2026-08-27T10:01:00Z", "value": 100.8},
])
```

### 查询：`scan` vs `scan_iter`

| 方法 | 行为 | 内存 | 选什么 |
|------|------|------|--------|
| `scan()` | 把 stream 一次性吃完，返回 `list[dict]` | 与结果集行数成正比，**全部驻内存** | 结果 ≤ 几万行 |
| `scan_iter()` | 返回 generator，逐行 `yield` | O(1)，与结果集大小无关 | 大表 / 不确定多大 / 流式处理 |

不传参数就是整表全列（`SELECT *`）；要条件 / 部分列就接在链上：`t.filter(...).select(...).scan_iter()`。不用自己写 SQL。

**经验值**：

- 结果 < 10k 行 → `scan`，省心。
- 结果 > 10k 行，或你不知道有多大 → `scan_iter` 包一层 `for` 循环。
- 处理完每一批就丢弃，**不要把 generator 用 `list(...)` 强转**，那等于退化成 `scan`。
- 仍可传完整 SQL（`scan(sql)`，只留给链写不出来的场景）；这时 **SQL 不能写分号 `;`**：一次只能执行一条语句，去掉结尾分号即可。

```python
# ✅ 正确：内存稳定
for row in t.scan_iter():
    process(row)

# ❌ 错误：等于 scan，大表会 OOM
rows = list(t.scan_iter())
```

### 读取：批量 vs 单行

需要查 N 个主键时，**永远用 `get_many([...])`**，不要 for 循环里调 `get`——前者一次 RPC，后者 N 次 RPC。四种表都有 `get_many`。

id 多少都可以直接传：服务端一次最多收 1000 个，超过的 SDK 自己按 1000 个一批拆开查、按原顺序拼回，不用在业务代码里分批。任何一批失败，整个调用就报错，不会返回只查了一半的结果。普通表读的是最新值，批与批之间如果有新写入，前后批可能看到不同时刻的数据；事件表、状态表绑定了区块，时间表绑定了时间桶，不受影响。

`get_many` 返回的列表**和入参等长、顺序一一对应**，没查到的位置是 `None`，所以直接 `zip` 就能配对，不用关心主键列叫什么名字。

```python
from blockdb import NormalTable
events = NormalTable("demo.event_log")

# ✅ 一次 RPC
rows = events.get_many(ids)
for rid, row in zip(ids, rows):
    if row is None:
        continue          # 这个 id 没有对应的行

# ❌ N 次 RPC，N=1000 时延会爆炸
rows = [events.get(i) for i in ids]
```

### 写太快会怎样：两种"慢一点"信号

写入路径上有两个地方会说"你发太快了，等一下"。**两个都不是出错，也都没写进去任何东西**——都是在真正动手写之前就被挡回来的，所以重试不会写重、不会建重复 job。**SDK 会自己等、自己重发，你的代码看不到报错**，只会觉得"跑得比我发得慢"。

| 谁拦的 | 长什么样 | 多久放开 | 等待上限（env） |
|---|---|---|---|
| **proxy 实例限速** | `FAILED_PRECONDITION`，`ErrorInfo` 的 `domain` 为 `proxy`，`reason` 为 `INSTANCE_RATE_LIMITED` | 10 毫秒 | `BLOCKDB_RATE_LIMIT_WAIT_S`（默认 300 秒） |
| **写队列积压或停用** | `RESOURCE_EXHAUSTED` 配业务码 4，或 `UNAVAILABLE` 配业务码 8 | 等待容量释放或服务恢复 | `BLOCKDB_WRITE_QUEUE_WAIT_S`（默认 600 秒） |

单次请求大到空队列也放不下时，服务端返回 `INVALID_ARGUMENT` 和业务码 9。SDK 立即报错，提示如何减小请求。区块写入必须保持区块完整。Proxy 的 `ACCOUNT_THROTTLED` 表示账号额度受限，SDK 也会直接报告。

旧服务端没有结构化明细时，SDK 仍识别旧版的限速和队列积压文字。旧版业务码 4 可能包含超大请求，SDK 无法可靠区分，可能等到预算耗尽。

设 `0` = 一直等。**等过了上限还没放开，就原样抛出上面那个错误**（错误码不变，你原来 `except` 的写法照旧生效）——那种情况已经不是"慢一点"，多半是服务端真卡住了，报出来比干等着强。等超过 5 秒会往 stderr 打一行提示，免得看起来像卡死。

> **账号额度窗口**（`RESOURCE_EXHAUSTED: throttled for ...`）不在此列，SDK 不替你等：那是按账号算、跟付费挂钩的用量决定，不是"这一瞬间发快了"，照旧原样抛给你。

#### 第二种最值得说：写队列积压

三种表的在线写 `write(...)`（`NormalTable` / `EventTable`·`StateTable` / `TimeTable`）都是**异步写**：服务端把你这一整个请求先放进内存队列，再由少数几个 worker 慢慢刷进库。队列**按表分配额**，所以这个错误的意思很具体——

> **这张表正在被写得比它能刷进库的速度快。** 不是你的数据有问题，也不是你一个人的锅：同一张表所有人的写入共用这份配额。

SDK 的处理方式是**按表整体降速**：任何一个线程撞上积压，这张表上所有线程在发下一个请求前都会先等一会儿，等到写成功了再逐步放开。这比"各自重试"有用得多——8 个线程遇到 2 秒积压，实测各自重试会往服务端打 **3983 次**注定被拒的请求（服务端还得把每个 500 行的请求反序列化一遍才发现队列满），整体降速后只有 **23 次**。

回填这类长任务尤其注意：**别在 `except` 里自己写"重试 6 次、每次隔 2 秒"然后放弃**。队列积压清不掉 12 秒，这么写等于把一个能自己缓过来的情况变成整个任务挂掉。交给 SDK 等就行；真要控制，改 `BLOCKDB_WRITE_QUEUE_WAIT_S`。

#### 发得更聪明一点

```python
# 少发几次、每次多带点行（对 proxy 名额最有效）
t.write(rows)                  # ✅ 一次 500 行
for r in rows: t.write([r])    # ❌ 500 次调用，全在抢名额

# 但对「写队列积压」，更大的批不解决问题——队列是按字节算的。
# 真正有用的是同一张表别开太多线程，或者大批量回填改走 batch_write（走 S3，不进这个队列）。
t.batch_write(rows)
```

---

## 🧪 Debug 模式（写入预演 / 不落库）

开发调试时，最怕的是脏数据被误写到表里。`debug` 模式给所有**写入操作**加一道开关：

> **开启后，四种表的 `write` / `batch_write` / `delete` 都不会真正落库**，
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
from blockdb import NormalTable
events = NormalTable("demo.event_log")

events.write([{"id": "evt_001", "name": "login"}])
# 照常返回 True，但真实表里不会出现这行数据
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

> 看不懂上面的 L1 / L2 / EventTable / StateTable / TimeTable 在说什么？这一节把核心概念一次讲清，供随时回来查。

### BlockDB 是什么

BlockDB 是 ChainTable 专为链上数据设计的**逻辑多模型数据库**，同时**就是在线库**（不再需要先离线 ETL 再导出）。它解决链上数据三大痛点：**状态难追溯**、**事件难同步**（跨区块有处理顺序要求）、**链路太长**（要自建 ETL 队列）。对用户**只暴露 SDK API，不暴露 SQL**。

### 两层架构（L1/L2 = Online/Onchain）

| 层 | 别名 | SDK 类 | 职责 |
|----|------|--------|------|
| **L1** | Online / 存储层 | `NormalTable` | 普通在线表，高吞吐读写。既存非链上业务数据，也作为 L2 表的物理存储底座。 |
| **L2** | Onchain / 业务抽象层 | `EventTable` / `StateTable` / `TimeTable` | 为链上数据定制的逻辑表，感知 `blockHeight` / `blockId` / 分叉(reorg) / 共识高度。**本身不存数据**。 |

> 「L1/L2」与设计文档里的「Online/Onchain」是同一套东西的新旧叫法。

### 影子表机制（L2 → L1 自动映射）

建一张 L2 表时，BlockDB 自动在 L1 创建多张协作的普通表：

| L2 类型 | L1 映射表 |
|---|---|
| **Block State 表**（state，随高度更新、保留历史快照） | 主表（最新值）、`_archive`（历史高度值）、`_height`（处理进度/共识高度） |
| **Block Event 表**（event，发生即不可变、只追加） | 主表（原始事件）、`_height`。**不维护 `_archive`** |
| **TimeTable** | 主表（latest）、`_archive`（历史，复合主键 `(id,time_at)`） |

> ⚠️ 子表名是**下划线**前缀：`<l2_name>._archive` / `<l2_name>._height`。
> **双重操作**：既能用 L2 语义 API（按区块原子写、按区块/时刻读），也能用 `NormalTable(...)` 绕到底层影子表做行级访问（通常只读，如查 `_height`）。

### EventTable / StateTable —— 区块维度

按**区块高度**变化。读取自动注入 `height <= 目标高度`，保证不穿越共识。建表时定的是 event 还是 state，就用对应的类；用错服务端明确报错。

- `EventTable(id, block_id)` / `StateTable(id, block_id)`：区块锚点绑在表对象上，不传 = 读最新，而且是**每次读取时**的最新。
  服务端按表类型各查各的：状态表读它自己的主表（主表存的就是当前值），事件表取该 id 最高的那个版本。调用方不用先查什么高度再传下来。
- `get(id)` / `get_many(ids)`：以该区块为锚点查事件 / 状态快照。`get_many` 与入参等长、顺序对应，没查到的位置是 `None`。
- `get_block_rows(block)`：取某高度整块所有行。它问的往往不是表对象绑的那个块，所以块还是显式传。**只能在 Notebook 里用**：Function 里调用会被 BlockX 在运行前拒绝，Function 里改用 `get` / `get_many` 按 id 读，或把这张表设成 Pipeline 的 source，让行作为函数入参传进来。
- `get_consensus_height()`：这张表的共识高度（从 `start_height` 起每块都处理完了的那个高度）。服务端算，答 `0` = 还没共识。
- `write(rows, block_id)`：按区块**原子**写入。只给区块 id 就够了——高度和时间戳由服务端查出来，并盖到每一行的三个保留列上。
- `batch_write(rows, bundle_id)`：按 `bundle`（`int64` 高度区间标识）**原子**写入一批行。行数据**不走 gRPC**——SDK 直传 S3（服务端签的 presigned url），再通知服务端异步导入；返回 `True` 只代表 job 提交成功。前提是目标表已有服务端建好的 `<表名>._write` 表。
- **bundle 路径的行格式要求**：一个 bundle 跨一千个块，没有单一区块可以盖戳，所以每行必须自带 `block_height` + `block_id` + `block_timestamp`（块元信息可从 `chain.block.<链>` 查），`HASH` / `TXID` 这类列必须是合法的 32 位 hex（服务端二进制存储，校验严格）。缺三个区块列（或值为 `None`）时 SDK 直接抛 `ValueError`，不会上传；其余不满足的会让 job 变 `failed`，且 `_write` 表里不记原因。
- `WorldStateReadyEvent` = `{block_id, block_height, block_timestamp}`，是订阅流吐出来的数据单位——它说的是「到这个块为止，这个订阅描述的世界状态已经就绪」。字段名跟区块表行里的列名一致，所以从事件上取的和从行上读的是同一套拼写。传给读写接口的是 `block_id`（高度和时间戳由服务端从它解析）。

### 事件订阅 —— "虚拟智能合约"范式

每次写区块成功，BlockDB 自动产出 **BlockWriteEvent**（含表名、Block 信息、Data Hash）。`Subscribe.listen()` 是无限生成器、断连自动重连，逐个 yield 对齐后的 `WorldStateReadyEvent`，实现"生产→通知→消费"闭环——业务代码像虚拟合约一样跟着区块心跳运行，还能从已建模的主题表起订，把链路变成表到表的 ETL 流水线。

### 多表高度对齐 —— `Subscribe(tables, requires)`

状态机内建在 `Subscribe` 里（不再有单独的 `Aligned` 类）：`tables` 全部在高度 H ready **且** 每个 `requires` 共识高度 ≥ H 才放行该 H 的 `WorldStateReadyEvent`，每个高度只 yield 一次。**共识高度**直接问服务端（`EventTable.get_consensus_height()` / `GetConsensusHeight` rpc），SDK 不自己扫 `_height` 区间表；服务端答 0 = 还没共识（没处理过，或覆盖没从 `start_height` 起）。

起点由 `lookback`（区块数，含锚点块，默认 100，超出 1 小时回放窗口时默认值会自动减小）决定，只在第一次连接生效；之后重连走内部游标。要原始的、不对齐不去重的按表事件用 `listen_events()`。

### TimeTable —— 物理时间维度

按**物理时间**变化的状态序列。读写都传原始时刻，分桶由服务端做（SDK 不取整），桶的粗细按数据年龄走：3 天内 1min、100 天内 1h、更早 1d；同一个桶里只留对齐前 `time_at` 最大的那个点，相邻点变化 <0.1% 不重复记录。表结构固定 `{id, time_at, value}`。

### Reorg 免维护

链重组对用户透明：BlockDB 自动撤销失效区块的数据更改，多表写入原子化，无需自己处理一致性。

> 💡 **scan 的 SQL 不允许写分号 `;`**——一次只能执行一条 SQL，不支持多语句拼接。`scan` / `scan_iter` 传入的语句去掉结尾分号即可。

