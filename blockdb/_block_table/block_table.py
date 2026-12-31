"""EventTable and StateTable -- blockDB's two block-level table kinds.

They are separate types so the caller never has to remember which kind a given table is, and the
server rejects a read that picks the wrong one.

Both bind their block at construction:

    EventTable(table_id)             # reads the latest state
    EventTable(table_id, block_id)   # reads as of that block

The block is the table's anchor rather than an argument repeated on every call, so a function
processing one block builds the table once and reads from it as often as it likes.

Without a block, "latest" means the table's **consensus height**, worked out server-side. It is
not the highest row in the table: anything above the consensus height may still be rolled back by
a reorg, so reading from it would hand back data that can disappear. The server already tracks
that number, which is why the SDK does not look it up and pass it back down.
"""

from blockdb._errors import explained
from blockdb._grpc_client import blockdb as _client
from blockdb._removed import BLOCK_TABLE_METHODS, RemovedMethodHints
from blockdb._rows import require_block_columns as _require_block_columns
from blockdb._rows import require_uniform_columns as _require_uniform_columns


class _BlockTable(RemovedMethodHints):
    """Shared behaviour of the two block table kinds."""

    _removed_methods = BLOCK_TABLE_METHODS

    def __init__(self, table_id: str, block_id: str = None):
        self.name = table_id
        self.block_id = block_id

    def __repr__(self):
        if self.block_id is None:
            return f"{type(self).__name__}({self.name!r})"
        return f"{type(self).__name__}({self.name!r}, {self.block_id!r})"

    @explained("{cls}.get_block_rows")
    def get_block_rows(self, block):
        """Every row this table wrote for one block.

        **`None` and `[]` mean different things.** `[]` is an answer: the table processed that
        block and it holds nothing. `None` is the absence of one -- either the chain has no such
        block, or this table has not processed that height yet. Treating the two alike turns "not
        done yet" into "done, empty", which is how a downstream ends up skipping a height for good.

        It takes the block explicitly because it asks about a block other than the table's anchor
        as often as not.

        **Notebook only.** BlockX rejects function code that calls this before it runs: a backfill
        fans whole-block reads out across many parallel tasks, which overloads the server. Inside a
        function, read by id with `get()` / `get_many()`, or make the table a Pipeline source so
        its rows arrive as the function's input.
        """
        return _client.get_block_rows(self.name, block)

    @explained("{cls}.get_consensus_height")
    def get_consensus_height(self) -> int:
        """The table's consensus height: every block from start_height up to it has been processed.

        Answered by the server (it reads `<table>._height` and honours start_height); a table that
        has never been processed, or whose coverage does not reach back to the start block, gets 0.
        """
        return _client.get_consensus_height(self.name)

    @explained("{cls}.write", rows_arg=0, waited=True)
    def write(self, rows, block_id: str) -> bool:
        """Write one block's rows; True once the server has taken the request.

        Only the block id is needed: the server resolves its height and timestamp and stamps all
        three onto every row, so a row of its own carrying them is overwritten.
        """
        _client.upsert_block(self.name, block_id, rows)
        return True

    @explained("{cls}.batch_write", waited=True)
    def batch_write(self, rows, bundle_id: int) -> bool:
        """Write a whole bundle at once, via S3.

        The bundle is replaced wholesale. **True means the job was submitted, not that the data is
        stored** -- the import runs asynchronously on the server and its result is not available
        here.

        Unlike write(), this path stamps nothing: one bundle spans a thousand blocks, so there is
        no single block to take the values from and **every row must carry its own `block_id`,
        `block_height` and `block_timestamp`**. A row missing them, or carrying None, is rejected
        here with a ValueError; the server would fail the job without recording a reason.
        """
        rows = _require_block_columns(rows)
        _client.batch_upsert_block_bundle(self.name, bundle_id, rows)
        return True

    @property
    def meta(self):
        raise NotImplementedError(
            "EventTable / StateTable.meta is not exposed to users; "
            "use blockdb._grpc_client.blockdb.get_block_table(name) instead.")


class EventTable(_BlockTable):
    """A block table whose rows are events: things that happened at a block and stay there."""

    @explained("EventTable.get")
    def get(self, event_id):
        """This event as of the table's block, or None."""
        return _client.get_event(self.name, event_id, self.block_id)

    @explained("EventTable.get_many", rows_arg=0, waited=True)
    def get_many(self, event_ids):
        """One entry per requested id, in the same order; an id with no row is None."""
        return _client.batch_get_events(self.name, event_ids, self.block_id)


class StateTable(_BlockTable):
    """A block table whose rows are states: values that change from block to block.

    A read answers the newest version at or below the table's block, which is why the anchor
    matters far more here than for events.
    """

    @explained("StateTable.get")
    def get(self, state_id):
        """This object's state as of the table's block, or None."""
        return _client.get_state(self.name, state_id, self.block_id)

    @explained("StateTable.get_many", rows_arg=0, waited=True)
    def get_many(self, state_ids):
        """One entry per requested id, in the same order; an id with no row is None."""
        return _client.batch_get_states(self.name, state_ids, self.block_id)
