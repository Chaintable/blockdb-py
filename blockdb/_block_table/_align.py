"""Height alignment — the state machine behind `Subscribe.listen()`.

Internal: `Subscribe(tables=..., requires=...)` runs it, since a subscription is always aligned.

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
- Check C, only at a height whose block was replaced (see "Reorgs"): has every required table
  committed that block at H?

All hold -> yield the event at H from a source table (the first entry of `tables`). Otherwise
skip, keeping the state to retry on the next event. Each block is yielded at most once.

**Reorgs (a second block at the same height)**
Deduplication is by block, not by height, and only against the block yielded last: a height comes
round again whenever it is announced with a block other than the one yielded there last -- the
chain reorganised, possibly back to a block it had before (C -> X -> C). Dropping it as a repeat
would leave whatever the consumer did for the orphan in place for good (its rows carry the orphan's
block id, and `_height` already counts the height as done, so no hole repair revisits it).
- **Only the block yielded last is a repeat.** Its second announcement (the COMMITTED after a
  READABLE), a re-publish and a reconnect's replay are dropped. A block seen at the height earlier
  is not a repeat: the chain can switch back to it, and then it is the canonical block again.
- **The newest announcement wins.** BlockDB keeps the block committed last, and a table's
  announcements of one kind are taken to arrive in the order its blocks were committed, so the
  last announcement is the height's block. A stale replay is followed by the later announcements
  and ends on the same block. That order is an assumption the SDK cannot check: BlockDB commits,
  updates its cache and then publishes, on whichever replica wrote the block, so two replicas
  writing one height can publish their COMMITTEDs out of commit order. The height then ends on
  the block whose COMMITTED arrived last, not the one committed last; telling them apart takes an
  order the event does not carry (its created_at is whole seconds, stamped at publish).
- **COMMITTED decides; a READABLE only announces a block new to the height.** The two kinds are
  not ordered against each other: BlockDB sends a block's READABLE and COMMITTED from two branches
  running in parallel, so either can come first, and the next block's READABLE can come before the
  previous block's COMMITTED (A READABLE, B READABLE, A COMMITTED, B COMMITTED). Read as
  announcements, the late ones switch the height back to a block already replaced: it is emitted
  again, and a consumer running the two emissions concurrently can end on it. So, per source and
  height:
  - A READABLE announces only a block the source has neither announced by READABLE (still waiting
    for its COMMITTED) nor had committed there. Any other one -- after its own COMMITTED,
    re-published, replayed -- is dropped. A switch back to a block committed there before is
    announced by its COMMITTED instead, one commit later than early read would.
  - A COMMITTED for a block announced by READABLE only confirms it and is dropped. The READABLEs
    announced before that one stop waiting: if their COMMITTED still comes, it announces them.
  - Any other COMMITTED announces its block, as it always did, and the READABLEs still waiting
    stop waiting too: should it be the older write after all, their own COMMITTEDs announce them
    again, and the height still ends on the block whose COMMITTED arrived last.
  What this cannot tell apart, and leaves on the replaced block: a switch back to a block
  committed there before whose COMMITTED is lost on the way (its READABLE was dropped), and a
  replaced block's COMMITTED re-published after the newest one.
  Not handled either, as not seen on prod: a reconnect replays from the start of the cursor's
  second (the cursor is a COMMITTED's created_at, in whole seconds), so a replaced block's
  COMMITTED delivered in that second comes again and the height is emitted for it once more,
  before the newest block is emitted again last.
- **All sources must agree on the block.** A source's mark counts only while the block it
  announced last at the height is the height's block. When a source announces a different block
  at a held height, the other sources still on the old block are unmarked -- Check A then waits for
  every source to announce the new block, instead of joining one source's new block with another's
  orphan -- and a source whose last announcement already is the new block is marked again. A mark
  must not be cleared for good: a source does not announce a block twice, so the height would wait
  forever whenever a slower source's stale announcement (its late COMMITTED, or a replay running
  behind the other source's) briefly switched it away. A source repeating the block it announced
  before the switch (its COMMITTED after a READABLE) is its own repeat and does not switch the
  height back.
- **Required tables must have the new block too (Check C).** A consensus height says a table is
  done up to H, not which block it did H for. When a height's block is replaced, a required table
  is usually still on the replaced one there -- it is rewritten by its own pipeline a moment later
  -- and its consensus height already counts H as done, so Check B passes and the consumer reads
  the replaced block's results (prod, BSC 139,368,267: the transfer task for the new block ran
  before the token table had the token created in it, and two Transfers were lost for good). So at
  a height whose block was replaced, the height is also held until every required table's last
  COMMITTED at H names the block being emitted; that COMMITTED re-judges the height even when it
  moves no consensus height. COMMITTED events carry the block id, so this costs no rpc, and a
  height that only ever had one block is judged exactly as before. Every required table's
  COMMITTED is remembered for this, bounded like `_yielded`.
  A height waits for this at most REORG_REQUIRES_WAIT_S, counted from when Checks A and B pass:
  then it is emitted anyway, as it was before Check C existed, with a warning naming the tables --
  a lost COMMITTED, or a required table nobody rewrites, must not keep the height on the replaced
  block for good.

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

### What is held, and the cap on it
A height that is not aligned yet is held: its per-source marks and the event to yield. That is
cheap while every source is a few seconds apart, and unbounded when one is not -- a source still
backfilling 500M blocks behind the others (address_used_chain.arb, 2026-10) held every block of
the others for two weeks until the process ran out of memory, having emitted nothing at all. So:

- **Below the cap nothing changes.** A source that is merely slow is waited for exactly as before.
  The cap is HELD_MAX marks, i.e. HELD_MAX / (number of sources) heights.
- **At the cap a new height is not held any more**; it is recorded as dropped instead, merged into
  height ranges (`take_dropped()`), and its marks are let go. Heights already held keep being
  completed. The dropped heights are not lost to the caller: they are what a block target's hole
  repair finds in its `_height` once the lagging source catches up, and what an L1 target fills
  from the ranges themselves.
- **A height no source will ever complete is let go without waiting for the cap**: held for
  HOPELESS_GRACE_S while every source missing at it has already moved past it. If such a source
  was seen at or below that height, it skipped the height (an event lost on the way, a bundle
  write that emits none) and the height is recorded as dropped like the above. If it was only
  ever seen above it, the height lies before that source's part of this subscription (the lagging
  source's own events, far below where the others started) -- nothing this subscription was ever
  going to emit, so it is only counted.

### Not compensated
Out-of-order events and skipped blocks. A reorg is re-emitted (see above) but nothing is undone for
the orphan: the consumer is expected to overwrite it by writing the replacement block.
Check C covers the replaced height itself only: a height above it whose block was not replaced is
judged as before, so a required table that commits H+1 before its own replacement block at H can
still be read stale at H+1.
"""

import bisect
import random
import sys
import threading
import time
from collections import OrderedDict, deque

import grpc

from blockdb._grpc_client.blockdb import get_consensus_height
from blockdb._grpc_client.blockdb.events import KIND_COMMITTED, KIND_READABLE


# How many recently emitted heights an Aligner remembers (with the block yielded last at each), so
# each block is handed out once.
RECENT_HEIGHTS = 10000
# How many (source, height) marks may be held waiting for alignment. One costs ~800 bytes (the event
# included, measured on a prod pipeline), so this is ~250MB: hours of blocks on any chain, far beyond
# a source that is only seconds behind.
HELD_MAX = 300_000
# A held height every missing source has moved past is let go after this long (see the module doc).
HOPELESS_GRACE_S = 5 * 60
# How long a height whose block was replaced waits for the required tables to commit that block
# there, once nothing else holds it (Check C in the module doc). Normally they do within a second.
REORG_REQUIRES_WAIT_S = 60
# How often held heights are swept for ones nothing will complete.
SWEEP_S = 60
# Dropped ranges kept for the caller; past this the closest two are merged (a little over-coverage
# only re-processes heights, which is idempotent).
DROPPED_RANGES_MAX = 1000

class Aligner:
    """Feeds on `(table_id, WorldStateReadyEvent)` and yields the events whose height is aligned."""

    def __init__(self, tables, requires, *, held_max=HELD_MAX, clock=time.monotonic):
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
        self._held_max = held_max
        self._height_cap = max(1, held_max // len(self._sources))
        self._clock = clock
        self._held_since = {}            # held height -> clock time it was first held
        self._current = {}               # held height -> the block id the sources must agree on
        self._latest = {}                # held height -> {source: the block id it announced last there}
        # (source, height) -> what decides whether its next event announces anything (see
        # `_announces`). Outlives the hold, since a COMMITTED usually arrives after the height was
        # emitted off its READABLE, so it is bounded like `_yielded`: an evicted entry only makes a
        # late event count as an announcement, as every event did before.
        self._kinds = OrderedDict()
        self._kinds_max = RECENT_HEIGHTS * len(self._sources)
        # (required table, height) -> the block id of its last COMMITTED there, for Check C. Bounded
        # like `_yielded`: an evicted entry only makes a replaced height wait out its limit.
        self._required_blocks = OrderedDict()
        self._required_blocks_max = RECENT_HEIGHTS * max(1, len(self._requires))
        # Held heights whose block was replaced, so Check C applies -> clock time it started waiting
        # on Check C alone (None until Checks A and B pass). Only kept when there are requires.
        self._replaced = {}
        self._last_sweep = clock()
        # Read from other threads (backlog / take_dropped) while feed runs on the subscription
        # thread; guards only what follows, never an rpc.
        self._stats_lock = threading.Lock()
        self._seen = {t: None for t in self._sources}   # source -> (lowest, highest) height seen
        self._dropped = []               # merged dropped ranges not yet taken, ascending [[lo, hi], ...]
        self._dropped_blocks = 0         # heights ever dropped
        self._dropped_at_cap = 0         # ... of which because the cap was reached (a source far behind)
        self._before_window = 0          # heights let go because they predate a source's part of the stream
        self._last_drop_at = None        # clock time of the latest drop

    # ---- what other threads may read ----
    def backlog(self) -> dict:
        """A snapshot of what is held and what was dropped; safe to call from any thread.

        - `held`: (source, height) marks waiting for alignment; `held_max`: the cap on them.
        - `dropped_blocks`: heights dropped so far (a height dropped again after being taken
          counts again); `dropped_ranges`: those not yet taken by
          `take_dropped()`; `last_drop_age_s`: seconds since the latest drop (None: none yet).
        - `dropped_at_cap`: of `dropped_blocks`, the ones dropped because `held` reached `held_max`
          -- a source far behind the others -- rather than skipped by a source.
        - `before_window`: heights let go because they predate another source's part of the
          stream (nothing to fill; see the module doc).
        - `seen`: per source, the (lowest, highest) height it delivered, or None.
        """
        with self._stats_lock:
            last = self._last_drop_at
            return {
                "held": sum(len(s) for s in self._ready.values()),
                "held_max": self._held_max,
                "dropped_blocks": self._dropped_blocks,
                "dropped_at_cap": self._dropped_at_cap,
                "dropped_ranges": [tuple(r) for r in self._dropped],
                "last_drop_age_s": None if last is None else self._clock() - last,
                "before_window": self._before_window,
                "seen": dict(self._seen),
            }

    def take_dropped(self) -> list:
        """The dropped ranges `[(lo, hi), ...]` recorded since the last call, emptying them."""
        with self._stats_lock:
            out, self._dropped = [tuple(r) for r in self._dropped], []
            return out

    def _con_of(self, table_id: str) -> int:
        """A required table's current consensus height; looked up on the spot when no event for it
        has arrived yet (and cached in memory afterwards).

        Not initialised to 0, for two reasons:

        1. **A table whose start is not 0 would stall forever**: heights below the start never hold
           data (the server rejects such writes), so a watermark of 0 would keep those heights from
           ever passing Check B. An empty table's consensus is `start_height - 1` instead (see
           `_query_consensus_height`): "heights before the start are none of its business, let
           them through; wait for it from the start onwards".
        2. **No waiting for an event**: a required table may already have processed a lot, and a
           watermark of 0 until its first event would hold back every source height received
           before then. Looking it up right away removes that window.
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
        # A required table's COMMITTED names the block it now has at that height (Check C). Recorded
        # before either branch, so a dual-membership table's source branch already judges with it.
        if table_id in self._requires and kind == KIND_COMMITTED:
            self._note_required_block(table_id, event.block_height, event.block_id)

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
            # The block yielded last at its height is not marked again. Its second announcement (the
            # COMMITTED after a READABLE, or a re-publish) always arrives after `_judge` dropped what
            # was held for it, so marking it would leave an entry nothing ever clears -- one per
            # block per source, for the life of the process, and every diff-range scan below walks
            # them. Any other block is a reorg and is taken (see the module doc). If the height is
            # held for a newer block by then, the late one is taken like any other block, and the
            # hold clears it. Before any of that, an event that announces nothing new from this
            # source -- a COMMITTED confirming its READABLE, a READABLE after its COMMITTED -- is
            # dropped, even when another block's event came in between.
            h = event.block_height
            self._note_seen(table_id, h)
            self._maybe_sweep()      # first, so what nothing will complete makes room under the cap
            if (self._announces(table_id, h, event.block_id, kind)
                    and self._take_block(table_id, h, event.block_id)):
                # At the cap a new height is not held, but it is still marked and judged first:
                # with one source (and no requires holding it back) it aligns on the spot, and
                # dropping it would only make work for the repair.
                # The cap is on heights, a share of held_max per source, so the marks stay under
                # held_max however the sources' events interleave (a held height always takes the
                # marks of the other sources: that is how it completes).
                new = h not in self._held_since
                over = new and len(self._held_since) >= self._height_cap
                self._ready[table_id].add(h)
                self._blocks[table_id][h] = event
                self._held_since.setdefault(h, self._clock())
                emitted = False
                for out in self._judge([h]):
                    emitted = True
                    yield out
                if over and not emitted:
                    self._let_go(h)
                    self._record_dropped(h, at_cap=True)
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
            candidates = set()
            if new_con > old_con:
                # Diff range (old_con, new_con]: only test heights in it that a source marked ready
                for t in self._sources:
                    for ready_h in self._ready[t]:   # not h: a dual-membership table just used it above
                        if old_con < ready_h <= new_con:
                            candidates.add(ready_h)
            if event.block_height in self._replaced:
                # This COMMITTED may be the replacement block a replaced height waits for (Check
                # C), and it rarely moves the consensus height: the table had that height already.
                candidates.add(event.block_height)
            for out in self._judge(sorted(candidates)):
                yield out
        # A replaced height that waited Check C out is emitted on whatever event comes next.
        if self._replaced:
            for out in self._judge(self._waited_out()):
                yield out
        # Tables that were not declared are ignored

    def _announces(self, table_id, h, block_id, kind) -> bool:
        """False for an event that announces nothing new from this source at `h`: COMMITTED decides,
        and a READABLE only announces a block new to the height (see the module doc)."""
        key = (table_id, h)
        state = self._kinds.get(key)
        if state is None:
            state = self._kinds[key] = ([], [])
            if len(self._kinds) > self._kinds_max:
                self._kinds.popitem(last=False)
        # Blocks announced by READABLE still waiting for their COMMITTED, oldest first; blocks
        # committed there.
        waiting, committed = state
        if kind == KIND_READABLE:
            if block_id in waiting or block_id in committed:
                return False
            waiting.append(block_id)
            return True
        if block_id not in committed:
            committed.append(block_id)
        if block_id in waiting:
            del waiting[:waiting.index(block_id) + 1]
            return False
        waiting.clear()
        return True

    def _take_block(self, table_id, h, block_id) -> bool:
        """Decide whether this source's announcement of `block_id` at `h` is marked; False for a
        repeat. The newest announcement wins: a block other than the height's current one becomes
        its block, and the other sources' marks then count only where their last announcement is
        that block."""
        current = self._current.get(h)
        if current is None:
            yielded = self._yielded.block_at(h)
            if block_id == yielded:
                return False             # the block yielded last at this height: a repeat
            if yielded is not None:
                print(f"[subscribe] height {h:,} was announced again with a different block "
                      f"({block_id}; yielded there last: {yielded}): a reorg, so the height is "
                      f"processed again for the new block", flush=True)
                self._mark_replaced(h)
            self._current[h] = block_id
            self._latest[h] = {table_id: block_id}
            return True
        latest = self._latest.setdefault(h, {})
        if block_id == current:
            latest[table_id] = block_id
            return True                  # the block being waited for, from this or another source
        if latest.get(table_id) == block_id:
            return False                 # this source repeating what it announced before the switch
        print(f"[subscribe] height {h:,} was announced with a different block while held "
              f"({block_id}; held for: {current}): a reorg, so the height waits for the new block",
              flush=True)
        # Each source keeps the event it announced last: a mark on the replaced block stops
        # counting, and one on the new block counts again (see the module doc).
        for t in self._sources:
            held = self._blocks[t].get(h)
            if t == table_id or held is None:
                continue
            if held.block_id == block_id:
                self._ready[t].add(h)
            else:
                self._ready[t].discard(h)
        latest[table_id] = block_id
        self._current[h] = block_id
        self._mark_replaced(h)
        return True

    # ---- Check C: the required tables at a replaced height (see "Reorgs" in the module doc) ----
    def _note_required_block(self, table_id, h, block_id):
        key = (table_id, h)
        self._required_blocks[key] = block_id
        self._required_blocks.move_to_end(key)
        if len(self._required_blocks) > self._required_blocks_max:
            self._required_blocks.popitem(last=False)

    def _mark_replaced(self, h):
        # A new block restarts the wait: it is a different block for the required tables to commit.
        if self._requires:
            self._replaced[h] = None

    def _requires_behind(self, h) -> list:
        """The required tables whose last COMMITTED at `h` is not the height's block."""
        block = self._current.get(h)
        return [t for t in self._requires if self._required_blocks.get((t, h)) != block]

    def _waited_out(self) -> list:
        """Replaced heights that waited REORG_REQUIRES_WAIT_S on Check C alone. Each is no longer
        held for it, with a warning, and is returned to be judged once more."""
        now = self._clock()
        due = [h for h, since in self._replaced.items()
               if since is not None and now - since >= REORG_REQUIRES_WAIT_S]
        for h in due:
            del self._replaced[h]
            behind = self._requires_behind(h)
            if behind:
                have = ", ".join(f"{t}: {self._required_blocks.get((t, h))}" for t in behind)
                print(f"[subscribe] warning: height {h:,} moved to block {self._current.get(h)}, "
                      f"but after {REORG_REQUIRES_WAIT_S}s these required tables still have another "
                      f"block there ({have}); emitting the height anyway, so what it reads from "
                      f"them may be the replaced block's", file=sys.stderr, flush=True)
        return due

    def _judge(self, heights):
        for h in heights:
            if self._check_aligned(h):
                blk = self._pick_block_at(h)
                if blk is not None:
                    self._yielded.add(h, blk.block_id)
                    # The height is done with, so drop what was held for it. `_yielded` is bounded
                    # on its own, but without this the two per-table structures keep growing with
                    # every block for the life of the process -- which is the same slow leak the
                    # bounded window exists to avoid.
                    self._let_go(h)
                    yield blk

    # ---- the cap and the sweep (see "What is held" in the module doc) ----
    def _let_go(self, h):
        for t in self._sources:
            self._ready[t].discard(h)
            self._blocks[t].pop(h, None)
        self._held_since.pop(h, None)
        self._current.pop(h, None)
        self._latest.pop(h, None)
        self._replaced.pop(h, None)

    def _note_seen(self, table_id, h):
        with self._stats_lock:
            lo_hi = self._seen[table_id]
            if lo_hi is None:
                self._seen[table_id] = (h, h)
            elif h < lo_hi[0] or h > lo_hi[1]:
                self._seen[table_id] = (min(h, lo_hi[0]), max(h, lo_hi[1]))

    def _record_dropped(self, h, at_cap=False):
        with self._stats_lock:
            self._last_drop_at = self._clock()
            if _add_height(self._dropped, h):
                self._dropped_blocks += 1
                self._dropped_at_cap += at_cap
            if len(self._dropped) > DROPPED_RANGES_MAX:
                _merge_closest(self._dropped)

    def _maybe_sweep(self):
        now = self._clock()
        if now - self._last_sweep < SWEEP_S:
            return
        self._last_sweep = now
        with self._stats_lock:
            seen = dict(self._seen)
        for h, since in list(self._held_since.items()):
            if now - since < HOPELESS_GRACE_S:
                continue
            missing = [t for t in self._sources if h not in self._ready[t]]
            if not missing:
                continue          # every source has it: waiting on a required table, which will come
            if not all(seen[t] is not None and seen[t][1] > h for t in missing):
                continue          # a missing source has not got this far yet: it may still come
            self._let_go(h)
            if any(seen[t][0] <= h for t in missing):
                self._record_dropped(h)          # skipped by a source that was already streaming
            else:
                with self._stats_lock:
                    self._before_window += 1

    def _check_aligned(self, h: int) -> bool:
        # No "already yielded" test: a yielded height is let go, and it is only held again for a
        # block it has not yielded (`_take_block`).
        # Check A: every source table is ready at h
        for t in self._sources:
            if h not in self._ready[t]:
                return False
        # Check B: h <= every required table's consensus height
        for t in self._requires:
            if h > self._con_of(t):
                return False
        # Check C: at a replaced height, every required table has committed the height's block
        if h in self._replaced:
            behind = self._requires_behind(h)
            if behind:
                if self._replaced[h] is None:      # the wait's limit counts from here
                    self._replaced[h] = self._clock()
                    print(f"[subscribe] height {h:,} moved to block {self._current.get(h)}; holding "
                          f"it until {', '.join(behind)} committed that block there too "
                          f"(at most {REORG_REQUIRES_WAIT_S}s)", flush=True)
                return False
        return True

    def _pick_block_at(self, h: int):
        for t in self._sources:
            blk = self._blocks[t].get(h)
            if blk is not None:
                return blk
        return None


def _add_height(ranges, h) -> bool:
    """Merge height `h` into the ascending, disjoint, non-adjacent `ranges` ([[lo, hi], ...]) in
    place. False when it was already covered."""
    i = bisect.bisect_right(ranges, [h, float("inf")])   # ranges[i-1] is the last one starting at or below h
    if i and ranges[i - 1][1] >= h:
        return False
    joins_left = i and ranges[i - 1][1] == h - 1
    joins_right = i < len(ranges) and ranges[i][0] == h + 1
    if joins_left and joins_right:
        ranges[i - 1][1] = ranges[i][1]
        del ranges[i]
    elif joins_left:
        ranges[i - 1][1] = h
    elif joins_right:
        ranges[i][0] = h
    else:
        ranges.insert(i, [h, h])
    return True


def _merge_closest(ranges):
    """Merge the two neighbouring ranges with the smallest gap between them (in place)."""
    i = min(range(len(ranges) - 1), key=lambda k: ranges[k + 1][0] - ranges[k][1])
    ranges[i][1] = ranges[i + 1][1]
    del ranges[i + 1]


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


# Retrying the consensus lookup. The aligner calls it from inside `listen()`, so one blip on a
# blockdb node (connection refused while it restarts) used to escape the subscription as a raw gRPC
# traceback; the caller could resubscribe, but the user saw a page of red for a read that succeeds
# a second later. It is a read, so retrying it is always safe.
_CONSENSUS_ATTEMPTS = 5                 # 4 retries, sleeping ~1+2+4+8s between them
_CONSENSUS_RETRY_BASE_S = 1.0
_CONSENSUS_TRANSIENT = frozenset({
    grpc.StatusCode.UNAVAILABLE,
    grpc.StatusCode.DEADLINE_EXCEEDED,
})


def _consensus_height_with_retry(table_name: str) -> int:
    """`get_consensus_height`, retried on a transient failure (see _CONSENSUS_ATTEMPTS)."""
    delay = _CONSENSUS_RETRY_BASE_S
    for attempt in range(1, _CONSENSUS_ATTEMPTS + 1):
        try:
            return get_consensus_height(table_name)
        except grpc.RpcError as e:
            if e.code() not in _CONSENSUS_TRANSIENT or attempt == _CONSENSUS_ATTEMPTS:
                raise
            print(f"[blockdb] reading the consensus height of {table_name} failed "
                  f"({e.code().name}), retrying in {delay:.0f}s "
                  f"(attempt {attempt}/{_CONSENSUS_ATTEMPTS})", file=sys.stderr, flush=True)
        time.sleep(random.uniform(delay / 2, delay))
        delay *= 2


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
    con = _consensus_height_with_retry(table_name)
    if con == 0:
        return _start_height(table_name) - 1
    return con


class _RecentHeights:
    """The heights already emitted, with the block yielded last at each, over a bounded window.

    Bounded rather than a plain set because a subscription is meant to run for the life of the
    process, and an unbounded one grows with every block forever. The window only has to outlive
    the repeats the stream produces -- a block's two announcements (tens of milliseconds apart) and
    the re-publishes a reconnect replays -- so RECENT_HEIGHTS is generous by a wide
    margin. The block id is what tells a repeat from a reorg (see the module doc).
    """

    def __init__(self, keep=RECENT_HEIGHTS):
        self._keep = keep
        self._order = deque()
        self._seen = {}                  # height -> the block id yielded there last

    def add(self, height, block_id=None) -> None:
        if height in self._seen:
            self._seen[height] = block_id
            return
        self._seen[height] = block_id
        self._order.append(height)
        if len(self._order) > self._keep:
            self._seen.pop(self._order.popleft(), None)

    def block_at(self, height):
        """The block yielded last at an emitted height (None when it was not emitted, or evicted)."""
        return self._seen.get(height)

    def __contains__(self, height) -> bool:
        return height in self._seen
