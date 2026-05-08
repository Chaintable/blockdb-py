"""gRPC channel 工厂.

blockDB 服务端按服务拆端口（每个 service 一个 port），所以 channel 也按 service 区分。
auth / TLS 留到 Phase 8 (Q6)。

endpoint 解析顺序：
  显式参数 endpoint > 环境变量 BLOCKDB_<KIND>_ENDPOINT > 环境变量 BLOCKDB_HOST + 默认端口
  > 默认 host (127.0.0.1) + 默认端口

Service 端口映射（dev 联调环境，可通过环境变量覆盖）：
  table_read       :8009  TableReadService
  table_write      :8010  TableWriteService
  block_read       :8011  BlockReadService
  block_blockread  :8012  L2BlockReadService
  table_scan       :8013  TableScanService
  table_meta       :15151 TableMetaService
  block_meta       :15152 BlockMetaService
  block_write      :19302 BlockWriteService
  block_subscribe  :19303 BlockSubscribeService
"""

import os
import grpc

_DEFAULT_HOST = "172.24.163.216"  # dev2；可用 BLOCKDB_HOST 覆盖
_HOST_ENV = "BLOCKDB_HOST"

# Custom channel factory.  When set, _channel() delegates to it instead of
# creating a real gRPC channel.  This lets callers (e.g. blockx_executor)
# intercept all gRPC calls without modifying any other blockdb-py code.
#
# factory signature: (kind: str) -> channel-like
# kind is one of the keys in _PORTS below.
# Pass None to restore the default gRPC behaviour.
_channel_factory = None


def set_channel_factory(factory) -> None:
    """Install (or remove) a custom channel factory.

    When installed, every call to ``table_read_channel()``,
    ``table_write_channel()``, etc. returns ``factory(kind)`` instead of a
    real ``grpc.insecure_channel``.  The returned object only needs to expose
    the gRPC channel interface methods actually used by the stubs
    (``unary_unary``, ``unary_stream``, …).

    Pass *None* to restore the built-in gRPC channel creation.
    """
    global _channel_factory
    _channel_factory = factory

_PORTS = {
    "table_read": 8009,
    "table_write": 8010,
    "block_read": 8011,
    "block_blockread": 8012,
    "table_scan": 8013,
    "table_meta": 15151,
    "block_meta": 15152,
    "block_write": 19302,
    "block_subscribe": 19303,
}


def _resolve(kind: str, endpoint: str = None) -> str:
    if endpoint:
        return endpoint
    per_service = os.environ.get(f"BLOCKDB_{kind.upper()}_ENDPOINT")
    if per_service:
        return per_service
    host = os.environ.get(_HOST_ENV, _DEFAULT_HOST)
    return f"{host}:{_PORTS[kind]}"


def _channel(kind: str, endpoint: str = None):
    if _channel_factory is not None:
        return _channel_factory(kind)
    # TODO(Q6 / phase 8): auth / mTLS
    return grpc.insecure_channel(_resolve(kind, endpoint))


def table_read_channel(endpoint: str = None):
    return _channel("table_read", endpoint)


def table_write_channel(endpoint: str = None):
    return _channel("table_write", endpoint)


def block_read_channel(endpoint: str = None):
    return _channel("block_read", endpoint)


def block_blockread_channel(endpoint: str = None):
    return _channel("block_blockread", endpoint)


def table_scan_channel(endpoint: str = None):
    return _channel("table_scan", endpoint)


def block_write_channel(endpoint: str = None):
    return _channel("block_write", endpoint)


def block_subscribe_channel(endpoint: str = None):
    return _channel("block_subscribe", endpoint)


def table_meta_channel(endpoint: str = None):
    return _channel("table_meta", endpoint)


def block_meta_channel(endpoint: str = None):
    return _channel("block_meta", endpoint)
