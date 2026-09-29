"""Height alignment — the state machine behind `Subscribe.listen()`.

Internal. It used to be the public `Aligned` class wrapping a `Subscribe`; phase 3 folded it into
`Subscribe(tables=..., requires=...)` because a subscription is always aligned and there was never
a reason to build the two separately.

### Semantics (normative)

The core goal: only emit a block once every table has data ready at that height and the height has
reached consensus.

**Recorded state**
- Source tables (`tables`): per-table `{height: ready}` (implemented as set[height]). The event
  behind each (table, height) is stored as well, for use when yielding.
- Required tables (`requires`): a per-table scalar consensus height.

**Event handling**
- A source table event (height H):
  1. mark `ready[table].add(H)` and store the block;
  2. feed H into the alignment check.
- A required table event:
  1. read the table's consensus height `new_con`;
  2. compare with `old_con`:
     - `new_con <= old_con` (unchanged or rolled back): only update memory, run no check.
     - `new_con > old_con` (advanced): compute the diff range `(old_con, new_con]`, feed **every
       height in it that a source table has marked ready** into the check, and update memory.
- A table in **both** `tables` and `requires`: **both** branches run, source first (record ready /
  store the block) and required second (refresh the watermark and re-check the diff range), so
  scanning the diff range for candidates sees the height just marked. Leaving either out is wrong:
  as a source only, that table's consensus watermark stays at 0 forever and Check B is always
  false, so nothing is ever emitted; as a required only, nothing produces candidate heights and
  there is no block to yield.

**Early read (event kinds)**
A block is announced twice: READABLE as soon as it can be read, COMMITTED once it is durable. The
two branches above read them differently on purpose:
- A **source** takes either, whichever arrives first. That is what early read buys, and it is also
  required for correctness in one case: an oversized trace block skips the server cache and is only
  ever announced as COMMITTED, so a source that waited for READABLE would skip it entirely.
- A **required** table acts on COMMITTED alone -- the only kind that moves a consensus height.

The join is not weakened by this. Check B below is evaluated against the consensus heights as they
stand when a height is judged, so a height marked ready off a READABLE is still held until every
required table is caught up at it. Early read only lets Check A pass sooner.

**Alignment check (join)**
For each height H under test:
- Check A: is every source table ready at H?
- Check B: is H <= every required table's consensus height?

Both hold -> yield the event at H from a source table (the first entry of `tables`). Otherwise
skip, keeping the state to retry on the next event. Each H is yielded at most once.

**Consensus height lookup**
A required table's consensus height comes from the server's `GetConsensusHeight` rpc; the SDK does
not read the `<table>._height` companion table itself. Server side it is the right edge of the
first contiguous processed range, and that range has to start at the table's `start_height` -- a
coverage that does not reach back to the start block means "no consensus yet" and answers **0**.

The only thing translated here (see `_query_consensus_height`): a 0 answer for a table whose
`start_height` is not 0 becomes `start_height - 1`. Left at 0 it would be a watermark below every
real height, and heights under the start -- which never hold data, the server rejects those writes
outright -- would sit on Check B waiting for a watermark that never comes, silently stalling the
whole pipeline.

Warning: if a derived table skips blocks in the middle (including "empty blocks" for which no task
was submitted), its coverage gets a gap and the first range stops before it -- which is exactly the
semantics `requires` wants: heights where required tables are not fully ready are held back. So the
driving side must submit a task for **every block** of a required table (an empty task for an empty
block advances the watermark) to keep coverage contiguous and the consensus height rising.

### Not compensated
Out-of-order events, skipped blocks, and heights already yielded before a rollback.
"""

from collections import deque

from blockdb._grpc_client.blockdb import get_consensus_height
from blockdb._grpc_client.blockdb.events import KIND_COMMITTED


# How many recently emitted heights an Aligner remembers, so each is handed out once.
RECENT_HEIGHTS = 10000

class Aligner:
    """Feeds on `(table_id, WorldStateReadyEvent)` and yields the events whose height is aligned."""

    def __init__(self, tables, requires):
        self._sources = list(tables)
        self._requires = list(requires)
        if not self._sources:
            raise ValueError(
                "Subscribe needs at least one table: the candidate heights, Check A's per-height "
                "condition and the yielded block all come from them. With only `requires` it would "
                "never emit anything.")
        self._ready = {t: set() for t in self._sources}
        self._blocks = {t: {} for t in self._sources}
        # Consensus heights of the required tables. **Filled lazily** (see `_con_of`) instead of
        # being initialised to 0.
        self._con_height = {}
        self._yielded = _RecentHeights()

    def _con_of(self, table_id: str) -> int:
        """A required table's current consensus height; looked up on the spot when no event for it
        has arrived yet (and cached in memory afterwards).

        This used to be initialised to **0**, which had two problems:

        1. **A table whose start is not 0 would stall forever**: heights below the start never hold
           data (the server rejects such writes), yet the watermark sat at 0, so those heights never
           passed Check B -- the pipeline silently emitted nothing. Now an empty table's consensus
           is `start_height - 1` (see `_query_consensus_height`), meaning "heights before the start
           are none of its business, let them through; wait for it from the start onwards".
        2. **Waiting for an event needlessly**: a required table may already have processed a lot,
           but until its first subscription event arrived the watermark was 0, holding back every
           source height received before that until the first required event produced a diff range.
           Looking it up right away removes that window.
        """
        con = self._con_height.get(table_id)
        if con is None:
            con = self._con_height[table_id] = _query_consensus_height(table_id)
        return con

    def feed(self, table_id: str, event, kind: int = KIND_COMMITTED):
        """Yield every event whose height became aligned because of this one.

        `kind` defaults to COMMITTED so a caller that has no kind to give (a test double, an older
        stream) is read as the durable announcement, which is what it is.
        """
        # A table in both lists must take both branches -- hence two independent ifs rather than
        # if/elif. The order is fixed: source marks ready first, then required refreshes the
        # watermark, so scanning the diff range below sees the height just marked; the other way
        # round misses one check and has to wait for the next event.
        #
        # The two branches read `kind` differently, and this asymmetry is the whole of early read:
        if table_id in self._ready:
            # A source takes **either kind, whichever arrives first**. READABLE means the table has
            # this height and it can be read, which is exactly what Check A asks. Waiting for the
            # committed one instead would give up the 0.4-1.1s early read is for -- and would drop
            # blocks outright, because an oversized trace block skips the server cache and is only
            # ever announced as COMMITTED.
            #
            # A height already emitted is not marked again. Its second announcement (the COMMITTED
            # after a READABLE, or a re-publish) always arrives after `_judge` dropped what was
            # held for it, so marking it would leave an entry nothing ever clears -- one per block
            # per source, for the life of the process, and every diff-range scan below walks them.
            h = event.block_height
            if h not in self._yielded:
                self._ready[table_id].add(h)
                self._blocks[table_id][h] = event
                for out in self._judge([h]):
                    yield out
        if table_id in self._requires and kind == KIND_COMMITTED:
            # A required table acts on the **committed announcement alone**, because that is the
            # only kind that moves a consensus height: READABLE here would spend a
            # GetConsensusHeight rpc to read back the value it already had.
            #
            # This is also what keeps early read safe, and it is worth being precise about, because
            # "aligning on the early event might emit a height whose requires are not caught up"
            # sounds right and is not. Check B is evaluated in `_check_aligned` against
            # `_con_of(t)` -- the consensus heights as they stand when the height is judged. How a
            # height came to be marked ready has no bearing on it. A height marked ready off a
            # READABLE still sits in `_ready` until every required table's watermark reaches it.
            #
            # Read the old watermark before querying the new one: `_con_of` looks it up itself the
            # first time (once per table for the whole process), and reversing the order would take
            # the freshly written value as the old one, making the diff range always empty.
            old_con = self._con_of(table_id)
            new_con = _query_consensus_height(table_id)
            self._con_height[table_id] = new_con
            if new_con > old_con:
                # Diff range (old_con, new_con]: only test heights in it that a source marked ready
                candidates = set()
                for t in self._sources:
                    for ready_h in self._ready[t]:   # not h: a dual-membership table just used it above
                        if old_con < ready_h <= new_con:
                            candidates.add(ready_h)
                for out in self._judge(sorted(candidates)):
                    yield out
        # Tables that were not declared are ignored

    def _judge(self, heights):
        for h in heights:
            if self._check_aligned(h):
                blk = self._pick_block_at(h)
                if blk is not None:
                    self._yielded.add(h)
                    # The height is done with, so drop what was held for it. `_yielded` is bounded
                    # on its own, but without this the two per-table structures keep growing with
                    # every block for the life of the process -- which is the same slow leak the
                    # bounded window exists to avoid.
                    for t in self._sources:
                        self._ready[t].discard(h)
                        self._blocks[t].pop(h, None)
                    yield blk

    def _check_aligned(self, h: int) -> bool:
        if h in self._yielded:
            return False
        # Check A: every source table is ready at h
        for t in self._sources:
            if h not in self._ready[t]:
                return False
        # Check B: h <= every required table's consensus height
        for t in self._requires:
            if h > self._con_of(t):
                return False
        return True

    def _pick_block_at(self, h: int):
        for t in self._sources:
            blk = self._blocks[t].get(h)
            if blk is not None:
                return blk
        return None


_start_height_cache = {}


def _start_height(table_name: str) -> int:
    """A table's [start height]: **anything below it does not exist by definition**. A non-block
    table, or one that cannot be found, counts as 0.

    The server-side write paths enforce it (anything below the start is QueryRejected) and consensus
    heights count from it, so the alignment side has to honour it too.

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
    """A required table's consensus height, from the server's `GetConsensusHeight` rpc.

    The server does the whole job: it reads `<table_name>._height` (right edge of the first
    contiguous range) and checks that range really starts at the table's `start_height`. The SDK
    neither scans `._height` nor merges ranges.

    One thing is translated here: the server collapses "no consensus yet" -- never processed, or a
    coverage that does not reach back to the start block -- into **0**. For a table whose start is
    not 0 that is turned back into `start_height - 1`, i.e. "nothing done from the start block
    onwards, heights before the start are none of its business"; see "Consensus height lookup" in
    the module docstring for why 0 would stall the pipeline.
    """
    con = get_consensus_height(table_name)
    if con == 0:
        return _start_height(table_name) - 1
    return con


class _RecentHeights:
    """The heights already emitted, over a bounded window.

    Bounded rather than a plain set because a subscription is meant to run for the life of the
    process, and an unbounded one grows with every block forever. The window only has to outlive
    the repeats the stream produces -- a block's two announcements (tens of milliseconds, measured
    in prod) and the re-publishes a reconnect replays -- so RECENT_HEIGHTS is generous by a wide
    margin.
    """

    def __init__(self, keep=RECENT_HEIGHTS):
        self._keep = keep
        self._order = deque()
        self._seen = set()

    def add(self, height) -> None:
        if height in self._seen:
            return
        self._seen.add(height)
        self._order.append(height)
        if len(self._order) > self._keep:
            self._seen.discard(self._order.popleft())

    def __contains__(self, height) -> bool:
        return height in self._seen
