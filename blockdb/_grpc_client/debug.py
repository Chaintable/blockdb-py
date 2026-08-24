"""debug mode switch. When enabled, the four write functions of the dispatcher layer
(upsert_rows / upsert_block / upsert_time_rows / delete_rows) short-circuit the real RPC and
instead write one JSON line into the FIFO named by the env var `TABLE_WRITE_FIFO_PATH` (created
and consumed by an external system).

Resolution order: set_debug(bool) > env var BLOCKDB_DEBUG=1 > off (default).

The log format and the FIFO write details are in blockdb._grpc_client.blockdb._debug_log.
"""

import os

_ENV = "BLOCKDB_DEBUG"
_runtime_debug = None  # None = unset; fall back to the env var


def set_debug(enabled: bool) -> None:
    global _runtime_debug
    _runtime_debug = bool(enabled)


def is_debug() -> bool:
    if _runtime_debug is not None:
        return _runtime_debug
    return os.environ.get(_ENV, "").lower() in ("1", "true", "yes", "on")
