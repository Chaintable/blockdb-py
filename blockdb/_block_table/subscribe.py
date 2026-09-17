"""L2 Subscribe — subscribe to L2 block events and yield `(table_id, Block)` tuples.

Typical usage:
    # a single table
    sub = Subscribe(tables=[t])
    for _, block in sub.listen():
        ...

    # several tables: usually handed to Aligned, so users do not consume sub directly
    sub = Subscribe(tables=[t1, t2, t3])
    aligned = Aligned(sub, loose_align=[...], strict_align=[...])
    for block in aligned.listen():
        ...

Design: it yields `(table_id, block)` rather than a bare `Block` because the multi-table case
needs table_id to align; `created_at` is Subscribe's internal reconnect cursor and is not yielded.

The server announces a block twice: READABLE as soon as it can be read, then COMMITTED once it is
durable. **Both are delivered** (`early_read=False` gives the committed ones only), so a height
arrives at whichever comes first. `listen_events()` is the form that also reports which kind each
event is; what is safe to do with each is spelled out there and in Aligned.

**listen() is long-running and only ends on close() (or when the consumer closes the generator).**
A broken stream is reconnected: the server ending a stream cleanly (idle timeout, restart,
rebalance all do) is no different from an error -- both only mean "this connection is gone", not
"there are no more events". An earlier version treated the former as normal completion and
returned, so the whole realtime pipeline exited as soon as upstream paused writing, and nobody
resubscribed when upstream came back.

Reconnects carry the cursor and the server replays the events from the outage (measured in prod:
a 5-minute-old cursor delivered the backlog within 0.3s). But the server's replay window is only
one hour (max_lookback) and an older cursor is rejected outright, so before reconnecting the
cursor is clamped to CURSOR_MAX_AGE_S -- the clamped-away blocks are missed and the caller fills
those holes by height (see blockx Pipeline.backfill).
"""

import threading
import time
from collections import deque

from blockdb._grpc_client import blockdb as _client
from blockdb._grpc_client.blockdb.events import KIND_COMMITTED, KIND_READABLE
from blockdb._block_table.block import Block
from blockdb._time_str import to_epoch as _to_epoch

RECONNECT_MIN_S = 1          # how long to wait before the first reconnect
RECONNECT_MAX_S = 30         # backoff ceiling: the longest gap between attempts when nothing connects
RECONNECT_LOG_INTERVAL_S = 60   # densest reconnect logging (do not flood when the server ends streams often)
# How old a reconnect cursor may be. The server has a replay window for start_timestamp
# (max_lookback, 1h by default) and rejects anything older with INVALID_ARGUMENT. When upstream
# pauses for hours the cursor stays on the last event and keeps ageing -- without clamping, we
# could no longer connect by the time upstream recovers, making the reconnect pointless. 30min
# leaves plenty of margin.
CURSOR_MAX_AGE_S = 30 * 60
# How many recently yielded blocks listen() remembers, to hand each one out once (see _RecentBlocks)
RECENT_BLOCKS = 10000


class Subscribe:
    # Event kinds, for consumers of listen_events(). COMMITTED means the block is committed to
    # the database; READABLE means it can already be read (from the server's cache) but is not
    # committed yet.
    COMMITTED = KIND_COMMITTED
    READABLE = KIND_READABLE

    def __init__(self, tables=None, start_at=None, early_read=True):
        """`start_at` is the starting cursor; `None` starts from the newest event.

        Two spellings are accepted: a **time string** (RFC3339 `'2026-08-17T00:00:00Z'` / `+08:00`,
        or `'YYYY-MM-DD HH:MM[:SS]'`; without a timezone it is UTC) and **epoch seconds** (int).
        On the wire this cursor is int64 seconds (the server's `created_at`), so strings are
        converted here. Strings are accepted because users almost always have time as a string --
        `block.timestamp` is RFC3339. This used to take an int only, and passing a string blew up
        inside `listen()` with the cryptic
        `'<' not supported between instances of 'str' and 'int'`.

        `early_read` is **on**: the server's READABLE events, which announce a block as soon as it
        can be read rather than once it is committed, are delivered along with the committed ones,
        so a height becomes available a few hundred milliseconds sooner. Nothing downstream of that
        is relaxed -- `Aligned` still moves a consensus height on COMMITTED alone, so a height is
        still held back until every depends table is committed at it. See listen_events() for what
        seeing both kinds obliges a consumer to do, and pass `early_read=False` to go back to the
        committed events only.
        """
        self.tables = tables or []
        self.start_at = _to_epoch(start_at)
        self.early_read = early_read
        self._call = None       # the current underlying gRPC call; close() uses it to stop a blocked recv
        self._stop = threading.Event()   # set = stop reconnecting (and wake up anything waiting in backoff)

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
        # Deduplicate (order preserved): a dual-membership table is both an Aligned trigger and a
        # depends, and callers often pass `loose + strict` straight in, so the same table appears
        # twice; subscribing twice would only deliver a duplicate copy of each event.
        seen = set()
        ids = []
        for t in self.tables:
            name = getattr(t, "name", t)
            if name not in seen:
                seen.add(name)
                ids.append(name)
        return ids

    def listen(self):
        """Long-running yield of `(table_id, Block)`, **each block once**; a broken stream is
        retried with backoff until close().

        A block is announced twice (READABLE then COMMITTED) and the stream repeats events on its
        own besides, so the one-block-one-yield contract this has always had is kept here by
        remembering the blocks already handed out. `listen_events()` is the raw form for consumers
        that want to see every event -- Aligned is one, because it has to refresh a consensus
        height on every committed event even for a height it has already emitted.
        """
        seen = _RecentBlocks()
        for table_id, block, _kind in self.listen_events():
            if seen.add(table_id, block.height):
                yield table_id, block

    def listen_events(self):
        """Same stream as listen(), as `(table_id, Block, kind)`.

        By default **a block arrives twice**: once as READABLE and once as COMMITTED, in either
        order, and either one may be missing or repeated. (With `early_read=False` only COMMITTED
        arrives, and this is listen() plus a constant.) Two rules for the consumer:

        - **Whichever arrives first wins, and dedupe by height yourself.** COMMITTED already
          implies readable, so there is nothing to gain by waiting for READABLE -- and waiting for
          it would silently skip blocks, because oversized trace blocks skip the server's cache and
          only ever get a COMMITTED.
        - **Dedupe the work, not the watermark.** COMMITTED is the only thing that moves a table's
          consensus height, so every COMMITTED must still refresh it even when that height was
          already processed off a READABLE. Swallowing the second event wholesale stalls the
          watermark, and with it every downstream that depends on the table (see Aligned).

        Unknown kinds are dropped rather than treated as COMMITTED: a future kind will mean
        something we do not implement, and guessing it is a block event would submit work twice.
        """
        start = self.start_at
        table_ids = self._table_ids()
        wait = RECONNECT_MIN_S
        last_log = 0.0
        muted = 0        # reconnects that happened quietly since the last log line (very frequent when the server ends a stream per event)
        try:
            while not self._stop.is_set():
                start = _fresh_enough(start)   # too old a cursor is rejected by the server (see CURSOR_MAX_AGE_S)
                try:
                    for ev in _client.subscribe_l2(table_ids, start,
                                                   self._remember_call):
                        kind = getattr(ev, "kind", KIND_COMMITTED)
                        # The cursor only follows COMMITTED. READABLE arrives first for the same
                        # block, so letting it advance the cursor would park it past a COMMITTED
                        # that has not been delivered yet -- and a reconnect replaying from there
                        # would never deliver it, losing that height's watermark refresh. Lagging
                        # the cursor only costs a few replayed events, which dedupe absorbs.
                        if ev.created_at and kind == KIND_COMMITTED:
                            start = ev.created_at   # reconnect cursor: resume after the last event
                        wait = RECONNECT_MIN_S      # an event means this connection is fine, reset the backoff
                        if kind == KIND_READABLE and not self.early_read:
                            continue
                        if kind not in (KIND_COMMITTED, KIND_READABLE):
                            continue
                        yield ev.table_id, Block.from_block_data(ev.block), kind
                    why = "the server ended the subscription stream normally"
                except Exception as e:   # noqa: BLE001 -- any exception only means "this connection is gone"
                    if self._stop.is_set():
                        break            # we cancelled it ourselves, this is not a fault
                    if start is not None and _rejected_request(e):
                        # The server rejected the request, most often because the cursor is outside
                        # the replay window. Retrying with the same cursor changes nothing, so drop
                        # it and listen to new blocks only (missed blocks are recovered by hole filling).
                        start = None
                        why = f"the server rejected this subscription ({e}) -> dropping the cursor, listening to new blocks only"
                    else:
                        why = f"subscription stream broke ({type(e).__name__}: {e})"
                if self._stop.is_set():
                    break
                # Log it: this used to continue silently, so a connection problem looked like a
                # hang and could not be diagnosed. But do not flood -- at most one line every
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


class _RecentBlocks:
    """The `(table, height)` pairs already yielded, over a bounded window.

    Bounded rather than a plain set because `listen()` is meant to run for the life of the process,
    and an unbounded one grows with every block forever. The window only has to outlive the gap
    between a block's two announcements (tens of milliseconds, measured in prod) and the repeats
    the stream produces on reconnect, so RECENT_BLOCKS is generous by a wide margin.
    """

    def __init__(self, keep=RECENT_BLOCKS):
        self._keep = keep
        self._order = deque()
        self._seen = set()

    def add(self, table_id, height) -> bool:
        """Record a block, returning True the first time it is seen (i.e. "yield this one")."""
        key = (table_id, height)
        if key in self._seen:
            return False
        self._seen.add(key)
        self._order.append(key)
        if len(self._order) > self._keep:
            self._seen.discard(self._order.popleft())
        return True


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
