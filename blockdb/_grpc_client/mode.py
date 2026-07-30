"""mock vs real 模式切换。Phase 1 完整实现。

读取顺序：运行时 set_mock(bool) > 环境变量 BLOCKDB_CLIENT_MODE=mock > 默认 real。
"""

import os
from typing import Optional

_ENV = "BLOCKDB_CLIENT_MODE"
_runtime_mock = None  # None=未设置；走环境变量
_environment_mock = None  # 首次读取后固定；热路径不反复访问 os.environ


def set_mock(enabled: Optional[bool]) -> None:
    """显式固定 mock/real；传 None 恢复环境变量模式并重新读取一次。"""
    global _runtime_mock, _environment_mock
    _runtime_mock = None if enabled is None else bool(enabled)
    if enabled is None:
        _environment_mock = None


def is_mock() -> bool:
    global _environment_mock
    if _runtime_mock is not None:
        return _runtime_mock
    if _environment_mock is None:
        _environment_mock = os.environ.get(_ENV, "").lower() == "mock"
    return _environment_mock
