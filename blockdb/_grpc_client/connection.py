"""gRPC channel 工厂.

blockDB 按 service 分组部署到 6 个 ELB，统一 :8080（SRE 规范），各 service 名沿用
TableReadService 等。默认连生产环境；设 BLOCKDB_ENV=dev（或共享 CHAINTABLE_ENV=dev）
切回 dev/test 环境。生产 endpoint 见 docs/生产环境/chaintable引擎侧生产环境配置.md，
dev 见 docs/修改endpoint/blockdb dev环境部署.md。auth / TLS 留到 Phase 8 (Q6)。

endpoint 解析顺序：
  显式参数 endpoint
  > 环境变量 BLOCKDB_<KIND>_ENDPOINT（单 service 覆盖，用于临时调试）
  > BLOCKDB_ENV / CHAINTABLE_ENV 选定环境的默认 ELB host:8080（默认 prod）
"""

import os
import grpc

_PORT = 8080

# ─── 环境选择 ────────────────────────────────────────────────────────────────
# 默认连生产环境（_PROD_ELBS）。要切回 dev/test，设环境变量：
#   BLOCKDB_ENV=dev     —— 仅本包切 dev
#   CHAINTABLE_ENV=dev  —— 共享变量，blockx-py / blockdb-py 一起切（本包专属变量优先）
# 取值不分大小写：prod/production → 生产；dev/test/testing/staging → dev/test。
_ENV_VAR = "BLOCKDB_ENV"
_SHARED_ENV_VAR = "CHAINTABLE_ENV"
_PROD_TOKENS = frozenset({"prod", "production"})
_DEV_TOKENS = frozenset({"dev", "test", "testing", "staging"})


def _env() -> str:
    """返回 'prod' 或 'dev'（默认 prod）。每次解析现读，便于进程内临时切换 / 测试。"""
    raw = (os.environ.get(_ENV_VAR) or os.environ.get(_SHARED_ENV_VAR) or "prod").strip().lower()
    if raw in _PROD_TOKENS:
        return "prod"
    if raw in _DEV_TOKENS:
        return "dev"
    raise ValueError(
        f"未知 {_ENV_VAR}/{_SHARED_ENV_VAR} 取值 {raw!r}；"
        f"prod 用 {sorted(_PROD_TOKENS)}，dev/test 用 {sorted(_DEV_TOKENS)}"
    )


# 生产环境（默认）：6 个 ELB（按 service 分组），统一 :8080。
# 见 docs/生产环境/chaintable引擎侧生产环境配置.md。
_PROD_ELBS = {
    "meta":       "blockdb-meta-627ca6a3ad9713e0.elb.ap-northeast-1.amazonaws.com",
    "read":       "blockdb-read-4a1a0be2b32c32af.elb.ap-northeast-1.amazonaws.com",
    "block_read": "blockdb-block-read-99c2b9d94650e250.elb.ap-northeast-1.amazonaws.com",
    "scan":       "blockdb-scan-3034a260ff6376c4.elb.ap-northeast-1.amazonaws.com",
    "write":      "blockdb-write-cd8648183da98da5.elb.ap-northeast-1.amazonaws.com",
    "subscribe":  "blockdb-subscribe-ae469325e531df28.elb.ap-northeast-1.amazonaws.com",
}
# dev/test 环境：设 BLOCKDB_ENV=dev 启用。对照 docs/修改endpoint/blockdb dev环境部署.md。
_DEV_ELBS = {
    "meta":       "blockdb-meta-dev-7f762321d6b82592.elb.ap-northeast-1.amazonaws.com",
    "read":       "blockdb-read-dev-e9ef76884dc9a81c.elb.ap-northeast-1.amazonaws.com",
    "block_read": "blockdb-block-read-dev-290e9edf7193f178.elb.ap-northeast-1.amazonaws.com",
    "scan":       "blockdb-scan-dev-150733f3c27a77e8.elb.ap-northeast-1.amazonaws.com",
    "write":      "blockdb-write-dev-defe4e302b87252a.elb.ap-northeast-1.amazonaws.com",
    "subscribe":  "blockdb-subscribe-dev-ed06cf02d6c313e0.elb.ap-northeast-1.amazonaws.com",
}
_ELBS_BY_ENV = {"prod": _PROD_ELBS, "dev": _DEV_ELBS}
# kind → 所属 ELB 分组。一个 ELB 上同时跑该组的多个 gRPC service（按方法路径区分）。
_KIND_ELB = {
    "table_meta": "meta", "block_meta": "meta", "time_meta": "meta",
    "table_read": "read", "block_read": "read", "time_read": "read",
    "block_blockread": "block_read",     # L2BlockReadService
    "table_scan": "scan",
    "table_write": "write", "block_write": "write", "time_write": "write",
    "block_subscribe": "subscribe",
}

# gRPC 默认 max_receive_message_length = 4MB，对 trace.eth 这种大表 SELECT *、
# filter_rows 拉大批行时一次就会 RESOURCE_EXHAUSTED
# （received message larger than max … vs. 4194304）。
# 之前抬到 64MB 仍不够（实测响应可超 64MB），这里直接放开上限：gRPC 约定
# -1 = 不限制（GRPC_ARG_MAX_{RECEIVE,SEND}_MESSAGE_LENGTH），即该参数能取到的最大值。
# 真正的硬上限退化为进程内存；send 也一并放开，写入大批行同理。
_MAX_MSG_BYTES = -1  # -1 = unlimited（gRPC 语义上的最大值）
_CHANNEL_OPTIONS = [
    ("grpc.max_receive_message_length", _MAX_MSG_BYTES),
    ("grpc.max_send_message_length", _MAX_MSG_BYTES),
]

# Custom channel factory.  When set, _channel() delegates to it instead of
# creating a real gRPC channel.  This lets callers (e.g. blockx_executor)
# intercept all gRPC calls without modifying any other blockdb-py code.
#
# factory signature: (kind: str) -> channel-like
# kind is one of the keys in _KIND_ELB above.
# Pass None to restore the default gRPC behaviour.
_channel_factory = None

# ─── 临时方案：非 meta 服务经 UDS 走 notebook 执行引擎的 proxy ──────────────────
# 链路：sdk --UDS--> proxy --TCP--> blockDB。设置了 PROXY_SOCKET_PATH（例如
# /var/task/proxy.sock）时，下列「非 meta」服务全部走这一个 socket 打到 proxy，
# 由 proxy 按 gRPC 方法路径 /blockdb.v1.<Service>/<Method> 转发到各后端，所以单个
# socket 就能承载全部非 meta 服务。meta 三件套本期仍直连 dev ELB。
#
# TODO(临时, 待统一): 未来所有服务（含 meta）统一走 proxy。届时——
#   · 读不到 PROXY_SOCKET_PATH，或
#   · socket 连不上
#   ——都将直接抛异常，不再像现在这样回落到 dev ELB 默认 endpoint（现阶段保留回落，便于过渡）。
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

    via ∈ {"proxy(UDS)", "elb"}，仅用于路由日志。显式 endpoint（调试用）优先级最高，
    会绕开 proxy。
    """
    if not endpoint and kind not in _META_KINDS:
        sock = os.environ.get(_PROXY_ENV)
        if sock:
            return f"unix:{sock}", "proxy(UDS)"
    return _resolve(kind, endpoint), "elb"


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
    elbs = _ELBS_BY_ENV[_env()]
    return f"{elbs[_KIND_ELB[kind]]}:{_PORT}"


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
