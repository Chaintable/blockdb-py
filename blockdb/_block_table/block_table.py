"""L2 BlockTable — blockDB block-level table.

A thin wrapper delegating to `grpc_client.blockdb`.
"""

from blockdb._grpc_client import blockdb as _client


class BlockTable:
    def __init__(self, name: str):
        self.name = name

    def __repr__(self):
        return f"BlockTable({self.name!r})"

    def get_state(self, state_id, current_block=None):
        return _client.get_state(self.name, state_id, current_block)

    def get_event(self, event_id, current_block=None):
        return _client.get_event(self.name, event_id, current_block)

    def get_block_rows(self, block):
        return _client.get_block_rows(self.name, block)

    def get_consensus_height(self) -> int:
        """The table's consensus height: every block from start_height up to it has been processed.

        Answered by the server (it reads `<table>._height` and honours start_height); a table that
        has never been processed, or whose coverage does not reach back to the start block, gets 0.
        """
        return _client.get_consensus_height(self.name)

    def upsert_block(self, block, rows, sync: bool = False):
        """Insert or update the rows of one block."""
        return _client.upsert_block(self.name, block, rows, sync)

    def batch_upsert_block_bundle(self, bundle, rows):
        """Bulk write per bundle: the row data is uploaded via S3 and only metadata travels over
        gRPC; returns a job_id.

        The whole bundle is treated as an overwrite. The import runs asynchronously on the server,
        so this returning does not mean the data is stored and the import result is not available
        here; use cancel_batch_write_job(job_id) to back out after submitting.
        """
        return _client.batch_upsert_block_bundle(self.name, bundle, rows)

    def cancel_batch_write_job(self, job_id):
        """Cancel a submitted batch write job (idempotent; cancelling a finished import does not roll it back)."""
        return _client.cancel_batch_write_job(self.name, job_id)

    @property
    def meta(self):
        raise NotImplementedError("Phase 8 -- the Meta proto is not finalised yet")
