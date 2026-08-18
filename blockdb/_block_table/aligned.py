"""Aligned — 多表高度对齐状态机.

消费 `Subscribe.listen()` 的 `(table_id, Block)` 流，按高度对齐后对外 yield `Block`。

### 语义（规范）

核心目标：确保多张表在同一高度下数据都 ready，且该高度已达共识，才输出 block。

**状态记录**
- Trigger 表（`loose_align`）：per-table `{height: ready}`（实现为 set[height]）。
  另存每个 (table, height) 对应的 Block，供 yield 时取用。
- Depends 表（`strict_align`）：per-table scalar `currentConHeight`（共识高度）。

**事件触发**
- 收到 Trigger 表事件（高度 H）：
  1. 标记 `trigger_ready[table].add(H)`；保存 block。
  2. 把 H 送到「对齐判定」。
- 收到 Depends 表事件：
  1. 查 `<table>._height` 算最新共识高度 `new_con`（见下「共识高度查询」）。
  2. 对比 `old_con = currentConHeight[table]`：
     - `new_con ≤ old_con`（无变化或回滚）：只更新内存，不触发判定。
     - `new_con > old_con`（推进）：算 diff 区间 `(old_con, new_con]`，
       把区间内**所有 trigger 表标记过 ready 的高度**送到判定；更新内存。
- 同一张表**两栖**（既在 `loose_align` 又在 `strict_align`）：上面两条**都**执行，
  顺序是先 trigger（记 ready / 存 block）再 depends（刷水位 + 补判 diff 区间），
  这样 diff 区间扫候选时能看到刚标上的那个高度。缺哪一条都不对：只当 trigger，
  这张表的共识水位永远停在 0、Check B 恒假 → 一条都放不出来；只当 depends，
  则没人产生候选高度、也没有 block 可 yield。

`loose_align` 至少要有一张表（候选高度、Check A、yield 的 block 全靠它），
空的话直接报错，不静默空转。

**对齐判定（Join）**
对每个待测高度 H：
- Check A：所有 trigger 表都在 H 上 ready？
- Check B：H ≤ 每个 depends 表的 `currentConHeight`？

两项都满足 → yield trigger 表（取 `loose_align` 第一个）在 H 上的 Block。
否则跳过，保留状态等下一次事件重试。同一 H 只 yield 一次。

**共识高度查询**
每个 depends 表 `T` 对应一张 L1 子表 `T._height`（注意是下划线 `_height`，
不是 `.height`）。每行是一段已处理的高度区间（写入侧已合并成极大连续区间）：
    `{id: <uuid>, block_height_start: int, block_height_end: int}`
共识高度 = **起始高度最小那行的 `block_height_end`**，即第一个连续区间的右边界
（不要求从 0 起）。服务端 `order_by block_height_start asc` + `limit=1` 取首行。

`._height` 一行都没有时（表还没被处理过），共识高度取 `start_height - 1`
——「一块都没处理，下一块该做的是起点那块」。**不能取 0**：起点不为 0 的表
（`start_height` 见下），比起点低的高度它永远不会有数据（服务端写入直接拒），
取 0 就会把这些高度一直卡在 Check B 上等一个永远不来的水位，整条管道静默停住。

⚠ 派生表如果漏处理中间块（含「空块」没提交 task），coverage 会出现 gap，
最小起始区间就停在 gap 前——这正是 strict_align 想要的语义：depends 没全 ready
的高度不放行。所以驱动侧要保证 depends 表**每个块都提交 task**（空块提交空
task 推进 watermark），coverage 才连续、共识高度才会持续上涨。

### Phase 3 简化 / TODO
- 乱序事件 / 跳块 / 回滚后已 yield 的 H 不做补偿。
"""

from blockdb._table.table import Table


class Aligned:
    def __init__(self, sub, loose_align=None, strict_align=None):
        self.sub = sub
        self._loose = [_name_of(t) for t in (loose_align or [])]
        self._strict = [_name_of(t) for t in (strict_align or [])]
        if not self._loose:
            raise ValueError(
                "Aligned 需要至少一张 loose_align（trigger）表：候选高度、Check A 的逐点"
                "条件、yield 出去的 block 都来自它。只给 strict_align 会永远不出数据。")
        self._trigger_ready: dict = {t: set() for t in self._loose}
        self._trigger_blocks: dict = {t: {} for t in self._loose}
        # depends 表的共识高度。**懒填**（见 `_con_of`），不再一律初始化成 0。
        self._con_height: dict = {}
        self._yielded: set = set()

    def _con_of(self, table_id: str) -> int:
        """depends 表当前的共识高度；还没收到过它的事件就现查一次（之后缓存在内存里）。

        原来这里是初始化成 **0**，两个毛病：

        1. **起点不为 0 的表会永久卡住**：比起点低的高度它永远不会有数据（服务端写入
           直接拒），水位却停在 0，这些高度就一直过不了 Check B——表现是管道静默不出数。
           现在空表的共识是 `start_height - 1`（见 `_query_consensus_height`），语义是
           「起点之前的高度不归它管，放行；起点及以后的等它」。
        2. **白等一个事件**：depends 表明明已经处理到很高了，但在收到它的第一个订阅事件
           之前水位一直算 0，那之前到的 trigger 高度全被压着，直到第一个 depends 事件
           来了算出 diff 区间才补判。现查一次就没这个空窗。

        走 `_query_consensus_height` 而不是直接查 start_height：一条路径，空表的兜底
        逻辑只在那一个地方写；顺带拿到的是真实水位而不是保守值。
        """
        con = self._con_height.get(table_id)
        if con is None:
            con = self._con_height[table_id] = _query_consensus_height(table_id)
        return con

    def listen(self):
        for tid, block in self.sub.listen():
            yield from self._process(tid, block)

    def _process(self, tid: str, block):
        # 两栖表（同时在 loose 和 strict 里）两支都要走 —— 所以是两个独立 if，不是 if/elif。
        # 顺序固定：先 loose 标 ready，再 strict 刷水位，这样下面 diff 区间扫候选时能看到
        # 刚标上的这个高度；反过来会漏判一次，得等下一个事件才补上。
        if tid in self._loose:
            h = block.height
            self._trigger_ready[tid].add(h)
            self._trigger_blocks[tid][h] = block
            yield from self._judge([h])
        if tid in self._strict:
            # 先取旧水位再查新的：`_con_of` 第一次会自己查一遍（同一张表整个进程就多这
            # 一次），顺序反了就会拿刚写进去的新值当旧值，diff 区间恒空。
            old_con = self._con_of(tid)
            new_con = _query_consensus_height(tid)
            self._con_height[tid] = new_con
            if new_con > old_con:
                # diff 区间 (old_con, new_con]，只测该区间内 trigger 标过 ready 的高度
                candidates = set()
                for t in self._loose:
                    for ready_h in self._trigger_ready[t]:   # 别用 h：两栖表时上面刚用过
                        if old_con < ready_h <= new_con:
                            candidates.add(ready_h)
                yield from self._judge(sorted(candidates))
        # 未声明的表：忽略

    def _judge(self, heights):
        for h in heights:
            if self._check_aligned(h):
                blk = self._pick_block_at(h)
                if blk is not None:
                    self._yielded.add(h)
                    yield blk

    def _check_aligned(self, h: int) -> bool:
        if h in self._yielded:
            return False
        # Check A: 所有 trigger 表在 h 都 ready
        for t in self._loose:
            if h not in self._trigger_ready[t]:
                return False
        # Check B: h ≤ 每个 depends 的共识高度
        for t in self._strict:
            if h > self._con_of(t):
                return False
        return True

    def _pick_block_at(self, h: int):
        for t in self._loose:
            blk = self._trigger_blocks[t].get(h)
            if blk is not None:
                return blk
        return None


def _name_of(t):
    return getattr(t, "name", t)


_start_height_cache: dict = {}


def _start_height(table_name: str) -> int:
    """表的【起始高度】：**比它低的高度按定义不存在**。非 block 表 / 查不到按 0。

    服务端三条写入路径都按它拦（低于起点一律 QueryRejected），共识高度也从它起算，
    所以对齐这边算水位也得认它。

    进程内缓存：服务端只允许改**空表**的 start_height，一张正在写的表这个值不会动。
    """
    if table_name in _start_height_cache:
        return _start_height_cache[table_name]

    import grpc
    from blockdb._grpc_client.blockdb import get_block_table

    try:
        meta = get_block_table(table_name)
    except grpc.RpcError as e:
        if e.code() != grpc.StatusCode.NOT_FOUND:
            raise
        meta = None      # 不是 block 表 → 没有区块高度这回事
    bt = (meta or {}).get("block_table") or {}
    h = int(bt.get("start_height") or 0)
    _start_height_cache[table_name] = h
    return h


def _query_consensus_height(table_name: str) -> int:
    """读 `<table_name>._height` 区间表，取共识高度。

    `._height` 每行是一段已处理的高度区间（写入侧 HeightManager 已把相邻/重叠
    区间合并成极大连续区间）：
        {id: <uuid>, block_height_start: int, block_height_end: int}
    共识高度 = 起始高度最小那行的 `block_height_end`，即第一个连续区间的右边界
    （不要求从 0 起）。**无行时返回 `start_height - 1`**（一块都没处理，下一块该做的
    是起点那块），不是 0——理由见模块 docstring「共识高度查询」。

    服务端按 `block_height_start asc` 排序后取首行（`limit=1`），不再客户端全量
    拉取 + 合并。
    """
    rows = Table(f"{table_name}._height").filter_rows(
        filters="", order_by="block_height_start asc", limit=1)
    if not rows:
        return _start_height(table_name) - 1
    return int(rows[0].get("block_height_end", 0))
