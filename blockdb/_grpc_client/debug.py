"""debug 模式开关。开启后，dispatcher 层 4 个写函数（upsert_rows /
upsert_block / upsert_time_rows / delete_rows）短路真实 RPC，转为把一行 JSON
写入 env `TABLE_WRITE_FIFO_PATH` 指向的 FIFO（由外部系统创建并消费）。

读取顺序：set_debug(bool) > 环境变量 BLOCKDB_DEBUG=1 > 默认关闭。

日志格式与 FIFO 写入细节见 blockdb._grpc_client.blockdb._debug_log。
"""

import os

_ENV = "BLOCKDB_DEBUG"
_runtime_debug = None  # None=未设置；走环境变量


def set_debug(enabled: bool) -> None:
    global _runtime_debug
    _runtime_debug = bool(enabled)


def is_debug() -> bool:
    if _runtime_debug is not None:
        return _runtime_debug
    return os.environ.get(_ENV, "").lower() in ("1", "true", "yes", "on")
