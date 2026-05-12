"""debug 模式开关。开启后，dispatcher 层 3 个写函数转为 stdout 打日志，不写后端。

读取顺序：set_debug(bool) > 环境变量 BLOCKDB_DEBUG=1 > 默认关闭。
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
