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

**对齐判定（Join）**
对每个待测高度 H：
- Check A：所有 trigger 表都在 H 上 ready？
- Check B：H ≤ 每个 depends 表的 `currentConHeight`？

两项都满足 → yield trigger 表（取 `loose_align` 第一个）在 H 上的 Block。
否则跳过，保留状态等下一次事件重试。同一 H 只 yield 一次。

**共识高度查询**
每个 depends 表 `T` 对应一张 L1 子表 `T._height`（注意是下划线 `_height`，
不是 `.height`）。每行是一段已处理的高度区间：
    `{id: <uuid>, block_height_start: int, block_height_end: int}`
共识高度 = 从最低 `block_height_start` 起、合并连续/重叠区间后**第一个连续段
的末尾**（即第一个 gap 之前的最高高度）。

⚠ 派生表如果漏处理中间块（含「空块」没提交 task），coverage 会出现 gap，
共识高度就停在 gap 前——这正是 strict_align 想要的语义：depends 没全 ready
的高度不放行。所以驱动侧要保证 depends 表**每个块都提交 task**（空块提交空
task 推进 watermark），coverage 才连续、共识高度才会持续上涨。

### Phase 3 简化 / TODO
- `_query_consensus_height` 当前一次性拉全部区间行在客户端合并；区间数大时
  应改为服务端聚合 / 提供直接的 consensus-height 查询接口。
- 乱序事件 / 跳块 / 回滚后已 yield 的 H 不做补偿。
"""

from blockdb._table.table import Table


class Aligned:
    def __init__(self, sub, loose_align=None, strict_align=None):
        self.sub = sub
        self._loose = [_name_of(t) for t in (loose_align or [])]
        self._strict = [_name_of(t) for t in (strict_align or [])]
        self._trigger_ready: dict = {t: set() for t in self._loose}
        self._trigger_blocks: dict = {t: {} for t in self._loose}
        self._con_height: dict = {t: 0 for t in self._strict}
        self._yielded: set = set()

    def listen(self):
        for tid, block in self.sub.listen():
            yield from self._process(tid, block)

    def _process(self, tid: str, block):
        if tid in self._loose:
            h = block.height
            self._trigger_ready[tid].add(h)
            self._trigger_blocks[tid][h] = block
            yield from self._judge([h])
        elif tid in self._strict:
            new_con = _query_consensus_height(tid)
            old_con = self._con_height.get(tid, 0)
            self._con_height[tid] = new_con
            if new_con > old_con:
                # diff 区间 (old_con, new_con]，只测该区间内 trigger 标过 ready 的高度
                candidates = set()
                for t in self._loose:
                    for h in self._trigger_ready[t]:
                        if old_con < h <= new_con:
                            candidates.add(h)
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
            if h > self._con_height.get(t, 0):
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


def _query_consensus_height(table_name: str) -> int:
    """读 `<table_name>._height` 区间表，算共识高度（连续覆盖水位）。

    `._height` 每行是一段已处理的高度区间：
        {id: <uuid>, block_height_start: int, block_height_end: int}
    共识高度 = 从最低 start 起、合并连续/重叠区间后第一个连续段的末尾
    （即第一个 gap 之前的最高高度）。无行时返回 0。

    ⚠ 一次性拉全部区间行在客户端合并；区间数大时应改为服务端聚合。
    """
    rows = Table(f"{table_name}._height").filter_rows(
        filters="", order_by="block_height_start asc", limit=0)
    if not rows:
        return 0
    rows = sorted(rows, key=lambda r: int(r.get("block_height_start", 0)))
    cov_end = int(rows[0].get("block_height_end", 0))
    for r in rows[1:]:
        start = int(r.get("block_height_start", 0))
        end = int(r.get("block_height_end", 0))
        if start <= cov_end + 1:
            cov_end = max(cov_end, end)
        else:
            break  # 第一个 gap，连续覆盖到此为止
    return cov_end
