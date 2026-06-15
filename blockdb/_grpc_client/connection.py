"""gRPC channel 工厂.

blockDB 各 service 部署在同一台 dev1 联调 server（172.24.163.216），按 service 拆
端口暴露 gRPC（端口对照 docs/修改endpoint/BlockDB Dev1 联调环境对接文档 V2.md）。
auth / TLS 留到 Phase 8 (Q6)。

endpoint 解析顺序：
  显式参数 endpoint
  > 环境变量 BLOCKDB_<KIND>_ENDPOINT（单 service 覆盖，用于 staging / 临时调试）
  > 默认 dev1 server host:port
"""

import os
import grpc

# dev1 联调 server：所有 service 同一 host，按 service 拆端口。切换环境时改这里即可。
# 端口对照 docs/修改endpoint/BlockDB Dev1 联调环境对接文档 V2.md。
_SERVER_HOST = "172.24.163.216"
_SERVER_PORTS = {
    # ── meta 三件套 ──────────────────────────────────────────────
    "table_meta":      9305,  # Table Meta Server    meta.v1.TableMetaService
    "block_meta":      9306,  # Block Meta Server    meta.block.v1.BlockMetaService
    "time_meta":       9309,  # Time Meta Server     meta.time.v1.TimeMetaService
    # ── Read API（GetRow/BatchGetRows/FilterRows/GetEvent/GetState/GetValue 同端口）──
    "table_read":      9307,  # Read API             GetRow / BatchGetRows / FilterRows
    "block_read":      9307,  # Read API             GetEvent / GetState
    "time_read":       9307,  # Read API             GetValue
    # ── Write API（UpsertRows/DeleteRows/UpsertTimeRows 同端口）────
    "table_write":     9308,  # Write API            UpsertRows / DeleteRows
    "time_write":      9308,  # Write API            UpsertTimeRows
    # ── 其余按 service 各自一个端口 ───────────────────────────────
    "block_write":     9313,  # Block Write Service  UpsertBlock / UpsertBlockBundle
    "block_blockread": 9310,  # Block Rows Read API  GetBlockRows
    "table_scan":      9311,  # Scan API             Scan
    "block_subscribe": 9314,  # Block Subscribe      Subscribe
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
# kind is one of the keys in _SERVER_PORTS above.
# Pass None to restore the default gRPC behaviour.
_channel_factory = None

# ─── 临时方案：非 meta 服务经 UDS 走 notebook 执行引擎的 proxy ──────────────────
# 链路：sdk --UDS--> proxy --TCP--> blockDB。设置了 PROXY_SOCKET_PATH（例如
# /var/task/proxy.sock）时，下列「非 meta」服务全部走这一个 socket 打到 proxy，
# 由 proxy 按 gRPC 方法路径 /blockdb.v1.<Service>/<Method> 转发到各后端，所以单个
# socket 就能承载全部非 meta 服务。meta 三件套本期仍直连 dev1 server。
#
# TODO(临时, 待统一): 未来所有服务（含 meta）统一走 proxy。届时——
#   · 读不到 PROXY_SOCKET_PATH，或
#   · socket 连不上
#   ——都将直接抛异常，不再像现在这样回落到 dev1 server 默认 endpoint（现阶段保留回落，便于过渡）。
_PROXY_ENV = "PROXY_SOCKET_PATH"
# meta 服务本期不走 proxy。
_META_KINDS = frozenset({"table_meta", "block_meta", "time_meta"})

# 每个 kind 的路由只往 stdout 打印一次：channel 是每发 RPC 新建的，不去重会刷屏。
_logged_kinds: set = set()


def _log_route(kind: str, target: str, via: str) -> None:
    if kind in _logged_kinds:
        return
    _logged_kinds.add(kind)
    print(f"[blockdb] channel kind={kind} via={via} target={target}", flush=True)


def _target(kind: str, endpoint: str = None):
    """解析该 kind 实际要拨的 gRPC target，返回 (target, via)。

    via ∈ {"proxy(UDS)", "server"}，仅用于路由日志。显式 endpoint（调试用）优先级最高，
    会绕开 proxy。
    """
    if not endpoint and kind not in _META_KINDS:
        sock = os.environ.get(_PROXY_ENV)
        if sock:
            return f"unix:{sock}", "proxy(UDS)"
    return _resolve(kind, endpoint), "server"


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
    return f"{_SERVER_HOST}:{_SERVER_PORTS[kind]}"


def _channel(kind: str, endpoint: str = None):
    if _channel_factory is not None:
        _log_route(kind, "<factory>", "factory")
        return _channel_factory(kind)
    # TODO(Q6 / phase 8): auth / mTLS
    target, via = _target(kind, endpoint)
    _log_route(kind, target, via)
    return grpc.insecure_channel(target, options=_CHANNEL_OPTIONS)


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
