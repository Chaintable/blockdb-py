"""gRPC channel 工厂.

blockDB 完全部署在 dev k8s：每个 service 一个 ELB（域名各不相同），统一在 :80
暴露 gRPC。auth / TLS 留到 Phase 8 (Q6)。

endpoint 解析顺序：
  显式参数 endpoint
  > 环境变量 BLOCKDB_<KIND>_ENDPOINT（单 service 覆盖，用于 staging / 临时调试）
  > 默认 per-service ELB
"""

import os
import grpc

# dev k8s 集群：每个 service 一个 ELB，统一在 :80 暴露 gRPC。切换正式环境时改这里即可。
_K8S_PORT = 80
_K8S_HOSTS = {
    "table_meta":      "blockdb-l1-meta-dev-6df16699ea34402e.elb.ap-northeast-1.amazonaws.com",
    "block_meta":      "blockdb-l2-meta-dev-3337bb0b05f47040.elb.ap-northeast-1.amazonaws.com",
    "table_read":      "blockdb-table-read-dev-92185ae71a2f9db4.elb.ap-northeast-1.amazonaws.com",
    "table_write":     "blockdb-table-write-dev-60e4db776b67149f.elb.ap-northeast-1.amazonaws.com",
    "block_read":      "blockdb-block-read-dev-7bf729b425df9ad2.elb.ap-northeast-1.amazonaws.com",
    "block_blockread": "blockdb-l2-block-read-dev-ce392ac7664d9ffa.elb.ap-northeast-1.amazonaws.com",
    "table_scan":      "blockdb-table-scan-dev-925a86440186e301.elb.ap-northeast-1.amazonaws.com",
    "table_subscribe": "blockdb-table-subscribe-dev-35fd1a9f2812b61b.elb.ap-northeast-1.amazonaws.com",
    "block_write":     "blockdb-block-write-dev-55eda7132ec84bb8.elb.ap-northeast-1.amazonaws.com",
    "block_subscribe": "blockdb-block-subscribe-dev-bf967aa7119c4b18.elb.ap-northeast-1.amazonaws.com",
    "time_read":       "blockdb-time-read-dev-128ea27cc7e21f3c.elb.ap-northeast-1.amazonaws.com",
    "time_write":      "blockdb-time-write-dev-9a633249ba49768e.elb.ap-northeast-1.amazonaws.com",
    # TimeMetaService 与 BlockMetaService 共用 L2 meta 部署，复用 block_meta ELB。
    "time_meta":       "blockdb-l2-meta-dev-3337bb0b05f47040.elb.ap-northeast-1.amazonaws.com",
}

# gRPC 默认 max_receive_message_length = 4MB，对 trace.eth 这种大表 SELECT *
# 一次拉就会 RESOURCE_EXHAUSTED。统一抬到 64MB（send 也一并放宽）。
_MAX_MSG_BYTES = 64 * 1024 * 1024
_CHANNEL_OPTIONS = [
    ("grpc.max_receive_message_length", _MAX_MSG_BYTES),
    ("grpc.max_send_message_length", _MAX_MSG_BYTES),
]

# Custom channel factory.  When set, _channel() delegates to it instead of
# creating a real gRPC channel.  This lets callers (e.g. blockx_executor)
# intercept all gRPC calls without modifying any other blockdb-py code.
#
# factory signature: (kind: str) -> channel-like
# kind is one of the keys in _K8S_HOSTS above.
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

def _resolve(kind: str, endpoint: str = None) -> str:
    if endpoint:
        return endpoint
    per_service = os.environ.get(f"BLOCKDB_{kind.upper()}_ENDPOINT")
    if per_service:
        return per_service
    return f"{_K8S_HOSTS[kind]}:{_K8S_PORT}"


def _channel(kind: str, endpoint: str = None):
    if _channel_factory is not None:
        return _channel_factory(kind)
    # TODO(Q6 / phase 8): auth / mTLS
    return grpc.insecure_channel(_resolve(kind, endpoint), options=_CHANNEL_OPTIONS)


def table_read_channel(endpoint: str = None):
    return _channel("table_read", endpoint)


def table_write_channel(endpoint: str = None):
    return _channel("table_write", endpoint)


def block_read_channel(endpoint: str = None):
    return _channel("block_read", endpoint)


def block_blockread_channel(endpoint: str = None):
    return _channel("block_blockread", endpoint)


def block_write_channel(endpoint: str = None):
    return _channel("block_write", endpoint)


def block_subscribe_channel(endpoint: str = None):
    return _channel("block_subscribe", endpoint)


def time_read_channel(endpoint: str = None):
    return _channel("time_read", endpoint)


def time_write_channel(endpoint: str = None):
    return _channel("time_write", endpoint)


def time_meta_channel(endpoint: str = None):
    return _channel("time_meta", endpoint)


def table_meta_channel(endpoint: str = None):
    return _channel("table_meta", endpoint)


def block_meta_channel(endpoint: str = None):
    return _channel("block_meta", endpoint)


def table_scan_channel(endpoint: str = None):
    return _channel("table_scan", endpoint)


def table_subscribe_channel(endpoint: str = None):
    return _channel("table_subscribe", endpoint)
