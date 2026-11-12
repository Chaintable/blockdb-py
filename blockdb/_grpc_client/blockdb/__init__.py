"""blockdb client dispatcher.

Callers above (the blockdb package) import directly, e.g.
`from blockdb._grpc_client.blockdb import get_row`, and this module routes to the real / mock
implementation according to grpc_client.mode.is_mock().
"""

import importlib as _importlib

from blockdb._grpc_client import mode as _mode
from blockdb._grpc_client import debug as _debug
from blockdb._grpc_client.blockdb import table_mock as _mock_table
from blockdb._grpc_client.blockdb import subscribe_mock as _mock_sub
from blockdb._grpc_client.blockdb import _debug_log

_real_table = None
_real_sub = None
_real_meta = None
_real_batch = None


def _table():
    global _real_table
    if _mode.is_mock():
        return _mock_table
    if _real_table is None:
        _real_table = _importlib.import_module("blockdb._grpc_client.blockdb.table")
    return _real_table


def _batch():
    """BatchWrite's mock reuses table_mock (the rows go straight into the in-memory store)."""
    global _real_batch
    if _mode.is_mock():
        return _mock_table
    if _real_batch is None:
        _real_batch = _importlib.import_module("blockdb._grpc_client.blockdb.batch")
    return _real_batch


def _sub():
    global _real_sub
    if _mode.is_mock():
        return _mock_sub
    if _real_sub is None:
        _real_sub = _importlib.import_module("blockdb._grpc_client.blockdb.subscribe")
    return _real_sub


def _meta():
    """Meta has no mock for now; it raises in mock mode."""
    global _real_meta
    if _mode.is_mock():
        raise NotImplementedError("blockdb meta mock not implemented yet")
    if _real_meta is None:
        _real_meta = _importlib.import_module("blockdb._grpc_client.blockdb.meta")
    return _real_meta


# ---------- L1 read ----------

def get_row(table_id, row_id):
    return _table().get_row(table_id, row_id)


def batch_get_rows(table_id, row_ids):
    return _table().batch_get_rows(table_id, row_ids)


def filter_rows(table_id, filters="", order_by="", limit=0, offset=0):
    return _table().filter_rows(table_id, filters, order_by, limit, offset)


def scan(sql):
    return _table().scan(sql)


def scan_iter(sql):
    return _table().scan_iter(sql)


# ---------- L1 write ----------

def upsert_rows(table_id, rows, condition=None):
    if _debug.is_debug():
        return _debug_log.log_upsert_rows(table_id, rows)
    return _table().upsert_rows(table_id, rows, condition)


def delete_rows(table_id, row_ids):
    if _debug.is_debug():
        return _debug_log.log_delete_rows(table_id, row_ids)
    return _table().delete_rows(table_id, row_ids)


# ---------- L2 read ----------

def get_event(table_id, event_id, current_block=None):
    return _table().get_event(table_id, event_id, current_block)


def get_state(table_id, state_id, current_block=None):
    return _table().get_state(table_id, state_id, current_block)


def batch_get_events(table_id, event_ids, current_block=None):
    return _table().batch_get_events(table_id, event_ids, current_block)


def batch_get_states(table_id, state_ids, current_block=None):
    return _table().batch_get_states(table_id, state_ids, current_block)


def get_block_rows(table_id, block):
    return _table().get_block_rows(table_id, block)


def get_consensus_height(table_id):
    return _table().get_consensus_height(table_id)


# ---------- L2 write ----------

def upsert_block(table_id, block, rows):
    if _debug.is_debug():
        return _debug_log.log_upsert_block(table_id, rows)
    return _table().upsert_block(table_id, block, rows)


# ---------- L2 batch write (via S3, see batch.py) ----------

def batch_upsert_block_bundle(table_id, bundle, rows):
    if _debug.is_debug():
        return _debug_log.log_batch_upsert_block_bundle(table_id, bundle, rows)
    return _batch().batch_upsert_block_bundle(table_id, bundle, rows)


def batch_upsert_rows(table_id, rows, condition=None):
    if _debug.is_debug():
        return _debug_log.log_batch_upsert_rows(table_id, rows)
    return _batch().batch_upsert_rows(table_id, rows, condition)


def batch_upsert_time_rows(table_id, rows):
    if _debug.is_debug():
        return _debug_log.log_batch_upsert_time_rows(table_id, rows)
    return _batch().batch_upsert_time_rows(table_id, rows)


def cancel_batch_write_job(table_id, job_id):
    if _debug.is_debug():
        return job_id  # debug mode has no real job, so cancelling is a no-op
    return _batch().cancel_write_job(table_id, job_id)


# ---------- L2 time ----------

def get_value(table_id, row_id, time_at):
    return _table().get_value(table_id, row_id, time_at)


def batch_get_values(table_id, row_ids, time_at):
    return _table().batch_get_values(table_id, row_ids, time_at)


def upsert_time_rows(table_id, time_at, rows):
    if _debug.is_debug():
        return _debug_log.log_upsert_time_rows(table_id, rows)
    return _table().upsert_time_rows(table_id, time_at, rows)


# ---------- Subscribe ----------

def subscribe_l2(tables, start_at=None, on_call=None, lookback=None):
    return _sub().subscribe_l2(tables, start_at, on_call, lookback)


# ---------- Meta ----------

def get_table(table_id):
    return _meta().get_table(table_id)


def create_table(table_id, type=""):
    return _meta().create_table(table_id, type)


def save_table(table_id, columns=None, indexes=None):
    return _meta().save_table(table_id, columns, indexes)


def drop_table(table_id):
    return _meta().drop_table(table_id)


def list_table(regex=".*", type=""):
    return _meta().list_table(regex, type)


def get_block_table(table_id):
    return _meta().get_block_table(table_id)


def create_block_table(table_id, type="", chain_id=""):
    return _meta().create_block_table(table_id, type, chain_id)


def save_block_table(table_id, columns=None, indexes=None):
    return _meta().save_block_table(table_id, columns, indexes)


def drop_block_table(table_id):
    return _meta().drop_block_table(table_id)


def list_block_tables(regex=".*", type=""):
    return _meta().list_block_tables(regex, type)


def get_chain(chain_id):
    return _meta().get_chain(chain_id)


def list_chains(state=None):
    return _meta().list_chains(state)


def get_time_table(table_id):
    return _meta().get_time_table(table_id)


def create_time_table(table_id):
    return _meta().create_time_table(table_id)


def save_time_table(table_id, id_type=""):
    return _meta().save_time_table(table_id, id_type)


def drop_time_table(table_id):
    return _meta().drop_time_table(table_id)


def list_time_tables(regex=".*"):
    return _meta().list_time_tables(regex)
