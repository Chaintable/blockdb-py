"""Aligned — the multi-table height alignment state machine.

It consumes the `(table_id, Block)` stream from `Subscribe.listen()` and yields `Block` values
aligned by height.

### Semantics (normative)

The core goal: only emit a block once every table has data ready at that height and the height
has reached consensus.

**Recorded state**
- Trigger tables (`loose_align`): per-table `{height: ready}` (implemented as set[height]).
  The Block behind each (table, height) is stored as well, for use when yielding.
- Depends tables (`strict_align`): a per-table scalar `currentConHeight` (the consensus height).

**Event handling**
- A trigger table event (height H):
  1. mark `trigger_ready[table].add(H)` and store the block;
  2. feed H into the alignment check.
- A depends table event:
  1. read `<table>._height` and compute the latest consensus `new_con` (see "Consensus height
     lookup" below);
  2. compare with `old_con = currentConHeight[table]`:
     - `new_con <= old_con` (unchanged or rolled back): only update memory, run no check.
     - `new_con > old_con` (advanced): compute the diff range `(old_con, new_con]`, feed **every
       height in it that a trigger table has marked ready** into the check, and update memory.
- A table with **dual membership** (in both `loose_align` and `strict_align`): **both** branches
  run, trigger first (record ready / store the block) and depends second (refresh the watermark
  and re-check the diff range), so scanning the diff range for candidates sees the height just
  marked. Leaving either out is wrong: as a trigger only, that table's consensus watermark stays
  at 0 forever and Check B is always false, so nothing is ever emitted; as a depends only, nothing
  produces candidate heights and there is no block to yield.

`loose_align` needs at least one table (candidate heights, Check A and the yielded block all come
from it); an empty one raises instead of silently spinning.

**Alignment check (join)**
For each height H under test:
- Check A: is every trigger table ready at H?
- Check B: is H <= every depends table's `currentConHeight`?

Both hold -> yield the Block at H from a trigger table (the first entry of `loose_align`).
Otherwise skip, keeping the state to retry on the next event. Each H is yielded at most once.

**Consensus height lookup**
Every depends table `T` has an L1 companion table `T._height` (note the underscore `_height`, not
`.height`). Each row is a processed height range (the write side already merges them into
maximal contiguous ranges):
    `{id: <uuid>, block_height_start: int, block_height_end: int}`
The consensus height is **the `block_height_end` of the row with the smallest start**, i.e. the
right edge of the first contiguous range (which need not start at 0). The server takes the first
row with `order_by block_height_start asc` + `limit=1`.

When `._height` has no rows at all (the table has never been processed), the consensus height is
`start_height - 1` -- "nothing processed yet, so the next block to do is the start block". It
**must not be 0**: for a table whose start is not 0 (see `start_height` below), heights below the
start will never hold data (the server rejects such writes outright), and using 0 would keep those
heights stuck on Check B waiting for a watermark that never comes, silently stalling the whole
pipeline.

Warning: if a derived table skips blocks in the middle (including "empty blocks" for which no task
was submitted), its coverage gets a gap and the smallest range stops before it -- which is exactly
the semantics strict_align wants: heights where depends are not fully ready are held back. So the
driving side must submit a task for **every block** of a depends table (an empty task for an empty
block advances the watermark) to keep coverage contiguous and the consensus height rising.

### Phase 3 simplifications / TODO
- Out-of-order events / skipped blocks / heights already yielded before a rollback are not compensated.
"""

from blockdb._table.table import Table


class Aligned:
    def __init__(self, sub, loose_align=None, strict_align=None):
        self.sub = sub
        self._loose = [_name_of(t) for t in (loose_align or [])]
        self._strict = [_name_of(t) for t in (strict_align or [])]
        if not self._loose:
            raise ValueError(
                "Aligned needs at least one loose_align (trigger) table: the candidate heights, "
                "Check A's per-height condition and the yielded block all come from it. With only "
                "strict_align it would never emit anything.")
        self._trigger_ready: dict = {t: set() for t in self._loose}
        self._trigger_blocks: dict = {t: {} for t in self._loose}
        # Consensus heights of the depends tables. **Filled lazily** (see `_con_of`) instead of
        # being initialised to 0.
        self._con_height: dict = {}
        self._yielded: set = set()

    def _con_of(self, table_id: str) -> int:
        """A depends table's current consensus height; looked up on the spot when no event for it
        has arrived yet (and cached in memory afterwards).

        This used to be initialised to **0**, which had two problems:

        1. **A table whose start is not 0 would stall forever**: heights below the start never hold
           data (the server rejects such writes), yet the watermark sat at 0, so those heights
           never passed Check B -- the pipeline silently emitted nothing. Now an empty table's
           consensus is `start_height - 1` (see `_query_consensus_height`), meaning "heights before
           the start are none of its business, let them through; wait for it from the start onwards".
        2. **Waiting for an event needlessly**: a depends table may already have processed a lot,
           but until its first subscription event arrived the watermark was 0, holding back every
           trigger height received before that until the first depends event produced a diff range.
           Looking it up right away removes that window.

        It goes through `_query_consensus_height` rather than reading start_height directly: one
        path, with the empty-table fallback written in a single place, and it yields the real
        watermark instead of a conservative one.
        """
        con = self._con_height.get(table_id)
        if con is None:
            con = self._con_height[table_id] = _query_consensus_height(table_id)
        return con

    def listen(self):
        for tid, block in self.sub.listen():
            yield from self._process(tid, block)

    def _process(self, tid: str, block):
        # A dual-membership table (in both loose and strict) must take both branches -- hence two
        # independent ifs rather than if/elif. The order is fixed: loose marks ready first, then
        # strict refreshes the watermark, so scanning the diff range below sees the height just
        # marked; the other way round misses one check and has to wait for the next event.
        if tid in self._loose:
            h = block.height
            self._trigger_ready[tid].add(h)
            self._trigger_blocks[tid][h] = block
            yield from self._judge([h])
        if tid in self._strict:
            # Read the old watermark before querying the new one: `_con_of` looks it up itself the
            # first time (once per table for the whole process), and reversing the order would take
            # the freshly written value as the old one, making the diff range always empty.
            old_con = self._con_of(tid)
            new_con = _query_consensus_height(tid)
            self._con_height[tid] = new_con
            if new_con > old_con:
                # Diff range (old_con, new_con]: only test heights in it that a trigger marked ready
                candidates = set()
                for t in self._loose:
                    for ready_h in self._trigger_ready[t]:   # not h: a dual-membership table just used it above
                        if old_con < ready_h <= new_con:
                            candidates.add(ready_h)
                yield from self._judge(sorted(candidates))
        # Tables that were not declared are ignored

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
        # Check A: every trigger table is ready at h
        for t in self._loose:
            if h not in self._trigger_ready[t]:
                return False
        # Check B: h <= every depends table's consensus height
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
    """A table's [start height]: **anything below it does not exist by definition**. A non-block
    table, or one that cannot be found, counts as 0.

    All three server-side write paths enforce it (anything below the start is QueryRejected) and
    consensus heights count from it, so the alignment side has to honour it too.

    Cached in-process: the server only allows changing start_height on an **empty** table, so it
    never moves for a table being written.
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
        meta = None      # not a block table -> there is no such thing as a block height
    bt = (meta or {}).get("block_table") or {}
    h = int(bt.get("start_height") or 0)
    _start_height_cache[table_name] = h
    return h


def _query_consensus_height(table_name: str) -> int:
    """Read the `<table_name>._height` range table and take the consensus height.

    Each row of `._height` is a processed height range (the write side's HeightManager already
    merges adjacent/overlapping ranges into maximal contiguous ones):
        {id: <uuid>, block_height_start: int, block_height_end: int}
    The consensus height is the `block_height_end` of the row with the smallest start, i.e. the
    right edge of the first contiguous range (which need not start at 0). **With no rows it returns
    `start_height - 1`** (nothing processed yet, so the next block to do is the start block) rather
    than 0 -- see "Consensus height lookup" in the module docstring.

    The server sorts by `block_height_start asc` and takes the first row (`limit=1`); the client no
    longer pulls everything and merges it.
    """
    rows = Table(f"{table_name}._height").filter_rows(
        filters="", order_by="block_height_start asc", limit=1)
    if not rows:
        return _start_height(table_name) - 1
    return int(rows[0].get("block_height_end", 0))
