"""Subscribe — one aligned stream of world-state-ready events over one or more block tables.

    # one table
    for event in Subscribe(tables=t).listen():
        ...

    # several sources, plus tables that must have caught up before a height is emitted
    sub = Subscribe(tables=[t1, t2], requires=[t3])
    for event in sub.listen():
        process(event.block_id)
    sub.close()

`listen()` yields a `WorldStateReadyEvent` only once **every table in `tables` has written that
height** and **every table in `requires` has reached consensus at or above it** -- that is what
makes it a statement about the world state rather than about one table's block. A subscription is
always aligned; splitting it into several subscriptions is how you say "do not align these".

`lookback` is how many blocks to walk back from each table's chain head before tailing live,
**counting the head itself** -- `lookback=100` starts at `head - 99`. The server resolves it per
table against that table's own chain and screens the replay back to it. `lookback=0` is live only.
Note the server's replay window is one hour whatever the block count says, so a lookback reaching
further back than that is rejected outright rather than silently shortened.

**What the underlying stream does**, and why the alignment state machine is
written to tolerate it:

- **Heights are not monotonic.** A replay delivers e.g. 352, 354, 353, 355.
- **A block arrives more than once.** Same table, same block id, same COMMITTED kind, `created_at`
  tens of seconds apart -- upstream re-published it. Each block is still emitted at most once
  because `_align` remembers what it has yielded.
- **A height can come with a second block.** After a reorg the replacement block is announced at a
  height that already had one; `_align` emits it again so the consumer can overwrite the orphan.
- **A block is announced twice, by kind.** READABLE as soon as it can be read, COMMITTED once it is
  durable; on `chain.trace.eth` the gap is 0.4-1.1s. Both feed the alignment, so a
  height becomes a candidate at whichever arrives first (`readiness=Committed` gives the committed
  ones only). This does not weaken the join -- see `_align` for why.
- **One table can be far behind the others** (still backfilling). What waits for it is held in
  memory up to a cap; past the cap heights are dropped and recorded as ranges rather than held
  until the process runs out of memory. `backlog()` / `take_dropped()` report them; a caller that
  reads neither gets a warning on stderr instead, so the drops are never silent.

`listen_events()` is the unaligned, per-table escape hatch that reports which kind each event is.

**listen() is long-running and only ends on close() (or when the consumer closes the generator).**
A broken stream is reconnected: the server ending a stream cleanly (idle timeout, restart, rebalance
all do) is no different from an error -- both only mean "this connection is gone", not "there are no
more events". Treating the former as completion would end a realtime pipeline the moment upstream
paused writing, with nobody resubscribing when it came back.

Reconnects carry a `created_at` cursor and the server replays the events from the outage (a
5-minute-old cursor delivers the backlog in well under a second). That cursor is internal -- it
takes over from `lookback` once the first event has arrived. The server's replay window is one hour
and an older cursor is rejected outright, so before reconnecting the cursor is clamped to
CURSOR_MAX_AGE_S -- the clamped-away blocks are missed and the caller fills those holes by height
(blockx's Pipeline.update does that for a block table target).
"""

import enum
import sys
import threading
import time

from blockdb._grpc_client import blockdb as _client
from blockdb._grpc_client.blockdb.events import KIND_COMMITTED, KIND_READABLE
from blockdb._block_table._align import Aligner
from blockdb._block_table.event import WorldStateReadyEvent

DEFAULT_LOOKBACK = 100       # blocks to replay before tailing live, counting the chain head itself
RECONNECT_MIN_S = 1          # how long to wait before the first reconnect
RECONNECT_MAX_S = 30         # backoff ceiling: the longest gap between attempts when nothing connects
RECONNECT_LOG_INTERVAL_S = 60   # densest reconnect logging (do not flood when the server ends streams often)
# How old a reconnect cursor may be. The server has a replay window for start_timestamp
# (max_lookback, 1h by default) and rejects anything older with INVALID_ARGUMENT. When upstream
# pauses for hours the cursor stays on the last event and keeps ageing -- without clamping, we
# could no longer connect by the time upstream recovers, making the reconnect pointless. 30min
# leaves plenty of margin.
CURSOR_MAX_AGE_S = 30 * 60
# While heights keep being dropped at the hold cap, listen() repeats its stderr warning this often
# (the first one is immediate). Only for callers that do not read backlog() / take_dropped().
DROP_WARN_S = 10 * 60


class Readiness(enum.Enum):
    """When a subscription counts a source table as having a height.

    - `RowsReady` (the default): as soon as the block's rows can be read, which is announced
      before it is committed -- 0.4-1.1s sooner on a big table.
    - `Committed`: only once the block is committed to the database.

    Either way a `requires` table is only counted as caught up once it is committed (see
    Subscribe). Both members are also exported on their own: `from blockdb import RowsReady`.
    """
    Committed = "committed"
    RowsReady = "rows_ready"


Committed = Readiness.Committed
RowsReady = Readiness.RowsReady


class Subscribe:
    # Event kinds, for consumers of listen_events(). COMMITTED means the block is committed to
    # the database; READABLE means it can already be read (from the server's cache) but is not
    # committed yet.
    COMMITTED = KIND_COMMITTED
    READABLE = KIND_READABLE

    def __init__(self, tables=None, requires=None, lookback=DEFAULT_LOOKBACK, readiness=RowsReady):
        """`tables` are the sources a height has to appear in; `requires` are the tables that have
        to have reached consensus at that height before it is emitted.

        Both take a single table (or table id) or a list of them, and both accept table objects or
        plain ids. `requires` defaults to none. A table may be in both lists -- that is a table
        which both triggers on its own heights and must be caught up.

        `lookback` is a number of blocks, **counting the chain head itself**: 100 starts at
        `head - 99`. 0 tails live only. Every table's window is resolved against its own chain, so
        subscribing to tables on different chains still means "the last N blocks of each".

        `readiness` is `RowsReady` by default: the server announces a block as READABLE as soon as
        its rows can be read, ahead of the committed announcement, and both feed the alignment -- so
        a height becomes a candidate at whichever arrives first, 0.4-1.1s sooner on a big table. It
        does **not** weaken the join: only a committed event moves a `requires` table's consensus
        height, so a height is still held back until every required table is caught up at it. Pass
        `readiness=Committed` for the committed events only.
        """
        self.tables = _as_names(tables, "tables")
        self.requires = _as_names(requires, "requires")
        self.lookback = int(lookback)
        if self.lookback < 0:
            raise ValueError(f"lookback is a number of blocks and cannot be negative: {lookback}")
        if not isinstance(readiness, Readiness):
            raise TypeError(f"readiness must be Committed or RowsReady (from blockdb import ...), "
                            f"got {readiness!r}")
        self.readiness = readiness
        # Cursor into the stream. It starts unset, meaning "use lookback"; the first event replaces
        # it with that event's created_at, so a reconnect resumes from there instead of replaying
        # the whole window again.
        self._cursor = None
        self._call = None       # the current underlying gRPC call; close() uses it to stop a blocked recv
        self._stop = threading.Event()   # set = stop reconnecting (and wake up anything waiting in backoff)
        self._aligner = None    # the current listen()'s alignment state, read by backlog() / take_dropped()
        # A caller that reads backlog() / take_dropped() reports drops itself (blockx's Pipeline
        # does), so listen() only warns for one that never does -- two warnings for one cause
        # would be noise.
        self._watched = False
        self._warned_at = None  # time of the last drop warning
        self._warned_cap = 0    # the aligner's at-cap drop count when it was given

    def backlog(self) -> dict:
        """What listen() is holding back and what it had to drop -- safe to call from another
        thread while listen() runs.

        A height is held until every source has it (and every required table is caught up). When
        one table is far behind the others that would be every block for as long as it takes, so
        the hold is capped and heights past the cap are **dropped** instead: not emitted, recorded
        as ranges for the caller to fill by height once the lagging table catches up (see
        `take_dropped()`; `_align` has the rules). Keys: `held`, `held_max`, `dropped_blocks`,
        `dropped_at_cap`, `dropped_ranges`, `last_drop_age_s`, `before_window`, `seen` ({table:
        (lowest, highest) height it delivered}). Before the first listen() everything is zero.

        Reading this (or `take_dropped()`) marks the caller as watching the drops: listen() then
        stops warning about them on stderr itself.
        """
        self._watched = True
        aligner = self._aligner
        if aligner is None:
            return {"held": 0, "held_max": 0, "dropped_blocks": 0, "dropped_at_cap": 0,
                    "dropped_ranges": [],
                    "last_drop_age_s": None, "before_window": 0,
                    "seen": {t: None for t in self.tables}}
        return aligner.backlog()

    def take_dropped(self) -> list:
        """The height ranges `[(lo, hi), ...]` listen() dropped since the last call (see
        backlog()), handing them over: each range is returned once."""
        self._watched = True
        aligner = self._aligner
        return aligner.take_dropped() if aligner is not None else []

    def close(self):
        """Stop listen(): cancel the current subscription stream so an iteration blocked on events
        ends right away.

        It may be called from **another thread** (gRPC allows cancelling across threads) -- which is
        exactly the point: while the consumer's main thread is blocked in `for ... in listen()`,
        there is no other way to shut the subscription down.
        """
        self._stop.set()
        self._cancel_call()

    def _cancel_call(self):
        """Cancel just this stream, without touching "should we keep subscribing" (used when
        listen() winds down)."""
        call, self._call = self._call, None
        if call is not None:
            try:
                call.cancel()
            except Exception:   # already broken / already cancelled, nothing to do
                pass

    def _table_ids(self):
        # Sources and requires are subscribed together, deduplicated and order preserved: a table
        # in both lists would otherwise be subscribed twice and deliver a duplicate of each event.
        seen = set()
        ids = []
        for name in list(self.tables) + list(self.requires):
            if name not in seen:
                seen.add(name)
                ids.append(name)
        return ids

    def listen(self):
        """Long-running yield of `WorldStateReadyEvent`, **each block once**; a broken stream is
        retried with backoff until close().

        A height is emitted once every table in `tables` has written it and every table in
        `requires` has reached consensus at or above it -- and at most once per block, however many
        times the stream repeats it. A reorg's replacement block is emitted again at the same
        height (see `_align`), so the consumer can overwrite what it did for the orphan.

        `listen_events()` is the raw form for consumers that want every event, because alignment
        has to refresh a consensus height on every committed event even for a height it has
        already emitted.
        """
        aligner = self._aligner = Aligner(self.tables, self.requires)
        self._warned_cap = 0
        # Every event goes in, kind and all. The two kinds are not interchangeable and `_align` is
        # where that is decided: a source table takes either (whichever arrives first), a required
        # table acts on the committed one alone. Filtering READABLE out here instead would throw
        # away the entire point of early read -- and it is not needed for safety, because Check B
        # is evaluated against the consensus heights at judge time no matter how a height came to
        # be marked ready.
        #
        # What a reconnect's replay sends again is the one thing left out (see `_Redelivery`): the
        # alignment already had those events, and fed again a block's late COMMITTED would read as
        # a switch back to it. The tracking belongs to this listen(): a new one starts a new
        # alignment, which needs the replay.
        for table_id, event, kind in self._events(drop_redelivered=True):
            for aligned in aligner.feed(table_id, event, kind):
                yield aligned
            if not self._watched:
                self._warn_if_dropping(aligner)

    def _warn_if_dropping(self, aligner):
        """Warn on stderr that heights are being dropped at the hold cap: at once, then every
        DROP_WARN_S while it goes on. Only says so -- the drops themselves are unchanged."""
        at_cap = aligner._dropped_at_cap
        if at_cap == self._warned_cap:
            return
        now = time.monotonic()
        if self._warned_at is not None and now - self._warned_at < DROP_WARN_S:
            return
        self._warned_at, self._warned_cap = now, at_cap
        b = aligner.backlog()
        seen = ", ".join(f"{t} {'none yet' if lo_hi is None else f'{lo_hi[1]:,}'}"
                         for t, lo_hi in b["seen"].items())
        print(f"[blockdb] warning: Subscribe.listen() is dropping heights: one of the tables is far "
              f"behind the others, and holding heights back for it reached the cap "
              f"({b['held_max']:,}). {b['dropped_blocks']:,} height(s) dropped so far are not "
              f"emitted. Highest height seen per table: {seen}. Backfill the lagging table first; "
              f"take_dropped() returns the dropped ranges to fill by height once it catches up.",
              file=sys.stderr, flush=True)

    def listen_events(self):
        """The raw, **unaligned** stream as `(table_id, WorldStateReadyEvent, kind)` -- one entry
        per event, per table, in whatever order and with whatever repeats the server delivers.

        The event type is the same, but at this level it says only "this **table** has this
        height", not that the world state is ready: nothing has been joined yet.

        This is the escape hatch for consumers that need the per-table events rather than aligned
        heights; `listen()` is the normal way in.

        By default **a block arrives twice**: once as READABLE and once as COMMITTED, in either
        order, and either one may be missing or repeated. (With `readiness=Committed` only COMMITTED
        arrives.) Two rules for the consumer:

        - **Whichever arrives first wins, and dedupe by height yourself.** COMMITTED already
          implies readable, so there is nothing to gain by waiting for READABLE -- and waiting for
          it would silently skip blocks, because oversized trace blocks skip the server's cache and
          only ever get a COMMITTED.
        - **Dedupe the work, not the watermark.** COMMITTED is the only thing that moves a table's
          consensus height, so every COMMITTED must still refresh it even when that height was
          already processed off a READABLE. Swallowing the second event wholesale stalls the
          watermark, and with it every downstream that depends on the table (see listen()).

        Unknown kinds are dropped rather than treated as COMMITTED: a future kind will mean
        something we do not implement, and guessing it is a block event would submit work twice.

        A reconnect resumes from the cursor's whole second, so the events of that second (and any
        READABLE after it) already yielded come again; they are yielded again here, as delivered.
        """
        yield from self._events(drop_redelivered=False)

    def _events(self, drop_redelivered):
        """listen_events(); with `drop_redelivered`, minus what a reconnect's replay sends again."""
        start = self._cursor
        table_ids = self._table_ids()
        redelivery = _Redelivery()
        wait = RECONNECT_MIN_S
        last_log = 0.0
        muted = 0        # reconnects that happened quietly since the last log line (very frequent when the server ends a stream per event)
        try:
            while not self._stop.is_set():
                start = _fresh_enough(start)   # too old a cursor is rejected by the server (see CURSOR_MAX_AGE_S)
                # lookback only applies to the very first connect. Once an event has arrived the
                # cursor is what resumes the stream, and replaying the whole window again on every
                # reconnect would re-deliver blocks the consumer already has.
                lookback = self.lookback if start is None else None
                redelivery.reconnect(start)
                try:
                    for ev in _client.subscribe_l2(table_ids, start,
                                                   self._remember_call, lookback):
                        kind = getattr(ev, "kind", KIND_COMMITTED)
                        # The cursor only follows COMMITTED. READABLE arrives first for the same
                        # block, so letting it advance the cursor would park it past a COMMITTED
                        # that has not been delivered yet -- and a reconnect replaying from there
                        # would never deliver it, losing that height's watermark refresh. Lagging
                        # the cursor only costs a few replayed events, which dedupe absorbs.
                        if ev.created_at and kind == KIND_COMMITTED:
                            if ev.created_at != start:
                                redelivery.cursor_moved(ev.created_at)
                            start = self._cursor = ev.created_at   # resume after the last event
                        wait = RECONNECT_MIN_S      # an event means this connection is fine, reset the backoff
                        if kind == KIND_READABLE and self.readiness is Committed:
                            continue
                        if kind not in (KIND_COMMITTED, KIND_READABLE):
                            continue
                        if drop_redelivered and redelivery.again(
                                (ev.table_id, getattr(ev.block, "id", None),
                                 getattr(ev.block, "height", None), kind, ev.created_at)):
                            continue
                        yield ev.table_id, WorldStateReadyEvent.from_block_data(ev.block), kind
                    why = "the server ended the subscription stream normally"
                except Exception as e:   # noqa: BLE001 -- any exception only means "this connection is gone"
                    if self._stop.is_set():
                        break            # we cancelled it ourselves, this is not a fault
                    if _rejected_request(e) and start is None and self.lookback:
                        # The server refused the **lookback** -- the caller named a window it
                        # cannot serve (a block count reaching past the one-hour replay window).
                        # Retrying changes nothing, and quietly dropping to live-only would hand
                        # back a different subscription than the one that was asked for, with the
                        # missing blocks never mentioned. Let it surface so the caller can lower
                        # lookback or backfill that range instead.
                        raise
                    if _rejected_request(e):
                        # A **cursor** the server will not accept, which past the replay window is
                        # what an outage longer than an hour looks like. Retrying with the same
                        # cursor changes nothing, so drop it and listen to new blocks only; the
                        # blocks in between are recovered by hole filling. Lookback is not used as
                        # a fallback here -- it reaches back from the chain head, not from where
                        # the cursor stopped, so it would replay a window that has nothing to do
                        # with the gap.
                        start = self._cursor = None
                        self.lookback = 0
                        why = f"the server rejected this subscription ({e}) -> dropping the cursor, listening to new blocks only"
                    else:
                        why = f"subscription stream broke ({type(e).__name__}: {e})"
                if self._stop.is_set():
                    break
                # Log it: a silent reconnect makes a connection problem look like a hang that cannot
                # be diagnosed. But do not flood -- at most one line every
                # RECONNECT_LOG_INTERVAL_S, counting the ones in between.
                now = time.monotonic()
                if now - last_log >= RECONNECT_LOG_INTERVAL_S:
                    more = f" ({muted} more reconnects before this)" if muted else ""
                    cursor = "with a cursor (the server replays the events from the outage)" if start is not None \
                        else "without a cursor, listening to new blocks only"
                    print(f"[subscribe] {why} -> reconnecting in {wait}s{more}"
                          f" ({len(table_ids)} tables, {cursor})", flush=True)
                    last_log, muted = now, 0
                else:
                    muted += 1
                if self._stop.wait(wait):   # wait out the backoff; close() wakes this immediately
                    break
                wait = min(wait * 2, RECONNECT_MAX_S)
        finally:
            # When the consumer breaks out or closes the generator, do not leak the underlying
            # stream. Only the stream is cancelled and _stop is left alone, so the same Subscribe
            # can listen() again (unless close() was called).
            self._cancel_call()

    def _remember_call(self, call):
        self._call = call
        if self._stop.is_set():   # close() raced with creating a new stream: cancel again so none is left unattended
            self._cancel_call()


class _Redelivery:
    """Which events a reconnect's replay sends again, so listen() does not feed them twice.

    The server replays from the start of the cursor's second (Kafka's offset for that time), and
    the cursor is a COMMITTED's created_at in whole seconds, so everything delivered from that
    second on comes again: the second's other events, and the READABLEs after it. Fed again, a
    block's COMMITTED that arrives after the next block's (A READABLE, B READABLE, A COMMITTED, B
    COMMITTED, then all four again) is a switch back to A, and A is emitted after B once more.

    The rule is never to change what the alignment ends on: feeding the replay again, as listen()
    always did, ends a height on the right block, so only what cannot matter is left out.
    - Only events delivered at or after the replay's second are expected again. Each of them lies
      past the replay's first offset, so the replay does send it. A replayed event is the stored
      message itself, created_at and all, so it is matched exactly; each one is expected once.
    - A table's events are in one partition, in order (the topic is keyed by table). Its replay is
      left out only while it repeats what was delivered: from its first event that is not
      expected -- one lost on the live path, an older one the writers' clocks put after the
      cursor, a second identical event -- the rest of its replay is fed as delivered. Left out,
      the repeats around such an event would make it look newer than them: a COMMITTED lost
      before the break would come back after the next block's and switch the height back.
    An event without a created_at is never expected.
    """

    def __init__(self):
        self._delivered = set()          # events delivered at or after the cursor's second
        self._expected = {}              # table -> its events the current replay sends again

    def reconnect(self, start):
        """A new connection replaying from `start` (whole seconds, inclusive; None: no replay)."""
        self._expected = {}
        if start is None:
            self._delivered.clear()
            return
        for e in self._delivered:
            if e[-1] >= start:
                self._expected.setdefault(e[0], set()).add(e)

    def again(self, event) -> bool:
        """True for an event the replay is sending again; otherwise it is recorded as delivered.
        `event` is a tuple whose first item is its table and last item its created_at."""
        expected = self._expected.get(event[0])
        if expected:
            if event in expected:
                expected.discard(event)
                return True
            del self._expected[event[0]]     # the rest of this table's replay is fed as delivered
        if event[-1]:
            self._delivered.add(event)
        return False

    def cursor_moved(self, cursor):
        """Forget what a replay from `cursor` is not expected to send again."""
        self._delivered = {e for e in self._delivered if e[-1] >= cursor}


def _fresh_enough(start):
    """Clamp the reconnect cursor into the server's replay window (see CURSOR_MAX_AGE_S). None passes through."""
    if start is None:
        return None
    floor = int(time.time()) - CURSOR_MAX_AGE_S
    return floor if start < floor else start


def _rejected_request(e) -> bool:
    """The server explicitly said "this request is not acceptable" (INVALID_ARGUMENT), as opposed
    to a connection-level fault."""
    try:
        import grpc
        return isinstance(e, grpc.RpcError) and e.code() == grpc.StatusCode.INVALID_ARGUMENT
    except Exception:   # grpc not installed / no code available: treat it as an ordinary fault
        return False


def _as_names(value, field: str) -> list:
    """Normalise `tables` / `requires` into a list of table ids.

    A single table (or id) is accepted as well as a list of them, because subscribing to one table
    is the common case and `tables=[t]` is noise. Table objects contribute their `.name`.
    """
    if value is None:
        return []
    if isinstance(value, (str, bytes)) or hasattr(value, "name"):
        value = [value]           # a single table, not an iterable of them
    try:
        items = list(value)
    except TypeError:
        raise TypeError(
            f"{field} takes a table (or table id), or a list of them, got "
            f"{type(value).__name__}") from None
    names = []
    for t in items:
        name = getattr(t, "name", t)
        if not isinstance(name, str) or not name:
            raise TypeError(f"{field} contains something that is not a table or a table id: {t!r}")
        names.append(name)
    return names
