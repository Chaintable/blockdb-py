"""gRPC channel factory.

Every service goes over UDS through the notebook execution engine's proxy (PROXY_SOCKET_PATH must
be set). Path: sdk --UDS--> proxy --TCP--> blockDB.
The proxy forwards to the matching backend by gRPC method path /blockdb.v1.<Service>/<Method>.
Direct ELB or intranet endpoints are no longer supported; the explicit endpoint argument is for
debugging only.
"""

import os
import threading
import grpc

# The gRPC default max_receive_message_length = 4MB, which a single SELECT * over a large table
# such as trace.eth exceeds with RESOURCE_EXHAUSTED. Raised to 64MB (send is widened too).
_MAX_MSG_BYTES = 64 * 1024 * 1024
_CHANNEL_OPTIONS = [
    ("grpc.max_receive_message_length", _MAX_MSG_BYTES),
    ("grpc.max_send_message_length", _MAX_MSG_BYTES),
]

# Default deadline for a unary RPC that sets none of its own.
#
# Without one, a call to a proxy or server that has wedged waits forever: the caller neither gets an
# answer nor an error to retry on. The value is a backstop against a hang, not a latency target --
# every unary call measured so far answers in milliseconds to seconds (writes are only enqueued
# server-side, and backpressure rejections come back at once), so 300s is two orders of magnitude of
# margin. BLOCKDB_RPC_TIMEOUT_S overrides it, read per call; 0 turns it off.
#
# Deliberately left without a deadline:
#   - streaming RPCs (Scan, Subscribe): a scan of a large table legitimately runs long and a
#     subscription is meant to stay open indefinitely, so a total-time deadline would cut both off
#     in normal operation. Only unary-unary calls are intercepted.
#   - channels from set_channel_factory (the blockx executor's in-process bridge): that runtime owns
#     its own call handling, and this module does not change it.
_RPC_TIMEOUT_ENV = "BLOCKDB_RPC_TIMEOUT_S"
_DEFAULT_RPC_TIMEOUT_S = 300.0


def _rpc_timeout():
    """The default deadline in seconds, or None for none."""
    raw = os.environ.get(_RPC_TIMEOUT_ENV, "")
    if not raw:
        return _DEFAULT_RPC_TIMEOUT_S
    try:
        value = float(raw)
    except ValueError:
        return _DEFAULT_RPC_TIMEOUT_S
    return value if value > 0 else None


class _CallDetails(grpc.ClientCallDetails):
    def __init__(self, method, timeout, metadata, credentials, wait_for_ready, compression):
        self.method = method
        self.timeout = timeout
        self.metadata = metadata
        self.credentials = credentials
        self.wait_for_ready = wait_for_ready
        self.compression = compression


class _DefaultDeadline(grpc.UnaryUnaryClientInterceptor):
    """Give a unary call the default deadline when the caller passed none; an explicit one wins."""

    def intercept_unary_unary(self, continuation, details, request):
        if details.timeout is None:
            timeout = _rpc_timeout()
            if timeout is not None:
                details = _CallDetails(
                    details.method, timeout, details.metadata, details.credentials,
                    getattr(details, "wait_for_ready", None), getattr(details, "compression", None))
        return continuation(details, request)


_DEFAULT_DEADLINE = _DefaultDeadline()

# Custom channel factory.  When set, _channel() delegates to it instead of
# creating a real gRPC channel.  This lets callers (e.g. blockx_executor)
# intercept all gRPC calls without modifying any other blockdb-py code.
#
# factory signature: (kind: str) -> channel-like
# Pass None to restore the default gRPC behaviour.
_channel_factory = None
_cache_lock = threading.RLock()
_channel_cache = {}
_stub_cache = {}
_CACHE_MISS = object()

# Legacy direct endpoints (no longer used in code, but the proxy uses them; kept for reference and
# for manually passing an endpoint while debugging):
#   prod meta/time_meta/block_meta: blockdb-meta-627ca6a3ad9713e0.elb.ap-northeast-1.amazonaws.com:8080
#   prod read/block_read/time_read: blockdb-read-4a1a0be2b32c32af.elb.ap-northeast-1.amazonaws.com:8080
#   prod block_blockread:           blockdb-block-read-99c2b9d94650e250.elb.ap-northeast-1.amazonaws.com:8080
#   prod table_scan:                blockdb-scan-3034a260ff6376c4.elb.ap-northeast-1.amazonaws.com:8080
#   prod write/block_write/time_write: blockdb-write-cd8648183da98da5.elb.ap-northeast-1.amazonaws.com:8080
#   prod block_subscribe:           blockdb-subscribe-ae469325e531df28.elb.ap-northeast-1.amazonaws.com:8080
#   dev  meta:       blockdb-meta-dev-7f762321d6b82592.elb.ap-northeast-1.amazonaws.com:8080
#   dev  read:       blockdb-read-dev-e9ef76884dc9a81c.elb.ap-northeast-1.amazonaws.com:8080
#   dev  block_read: blockdb-block-read-dev-290e9edf7193f178.elb.ap-northeast-1.amazonaws.com:8080
#   dev  scan:       blockdb-scan-dev-150733f3c27a77e8.elb.ap-northeast-1.amazonaws.com:8080
#   dev  write:      blockdb-write-dev-defe4e302b87252a.elb.ap-northeast-1.amazonaws.com:8080
#   dev  subscribe:  blockdb-subscribe-dev-ed06cf02d6c313e0.elb.ap-northeast-1.amazonaws.com:8080
_PROXY_ENV = "PROXY_SOCKET_PATH"

# The route of each kind is printed to stdout only once.
_logged_kinds: set = set()


def _log_route(kind: str, target: str, via: str) -> None:
    if kind in _logged_kinds:
        return
    _logged_kinds.add(kind)
    print(f"[blockdb] channel kind={kind} via={via} target={target}", flush=True)


def set_channel_factory(factory) -> None:
    """Install (or remove) a custom channel factory.

    When installed, ``get_stub()`` (and the ``*_channel()`` helpers) build on
    ``factory(kind)`` instead of a real ``grpc.insecure_channel``.  The
    returned object only needs to expose the gRPC channel interface methods
    actually used by the stubs (``unary_unary``, ``unary_stream``, …).

    Because channels and stubs are cached per kind, *factory* must be cheap
    and non-blocking: it runs while the cache lock is held, so a factory that
    performs I/O or re-enters blockdb would serialise every first-time
    channel lookup.  Resolve per-request state lazily inside the returned
    channel (see blockx_executor's BridgeChannel provider_getter) rather than
    capturing it at construction time — one channel is reused for the whole
    process.

    Pass *None* to restore the built-in gRPC channel creation.
    """
    global _channel_factory
    with _cache_lock:
        _channel_factory = factory
        # Stubs retain the channel they were constructed with. Invalidate
        # both layers atomically whenever routing changes so tests/reconnect
        # hooks never keep calling an old factory.
        _stub_cache.clear()
        stale = list(_channel_cache.values())
        _channel_cache.clear()
    # Release real gRPC channels (and their fds) instead of leaving them to
    # the GC.  Done outside the lock, and best-effort: factory-provided
    # channels are not required to implement close().
    for channel in stale:
        closer = getattr(channel, "close", None)
        if closer is None:
            continue
        try:
            closer()
        except Exception:  # noqa: BLE001 - teardown must not mask caller errors
            pass


def _proxy_target() -> str:
    """Return the UDS proxy target; raises when PROXY_SOCKET_PATH is unset."""
    sock = os.environ.get(_PROXY_ENV)
    if not sock:
        raise RuntimeError(
            "PROXY_SOCKET_PATH not set; blockdb only supports proxy connections. "
            "Set PROXY_SOCKET_PATH to the proxy Unix socket path."
        )
    return f"unix:{sock}"


def _channel(kind: str):
    channel = _channel_cache.get(kind, _CACHE_MISS)
    if channel is not _CACHE_MISS:
        return channel
    with _cache_lock:
        channel = _channel_cache.get(kind, _CACHE_MISS)
        if channel is not _CACHE_MISS:
            return channel
        if _channel_factory is not None:
            _log_route(kind, "<factory>", "factory")
            channel = _channel_factory(kind)
        else:
            target = _proxy_target()
            _log_route(kind, target, "proxy(UDS)")
            channel = grpc.intercept_channel(
                grpc.insecure_channel(target, options=_CHANNEL_OPTIONS), _DEFAULT_DEADLINE)
        _channel_cache[kind] = channel
        return channel


def get_stub(kind: str, stub_type):
    """Return one service stub per (channel kind, generated stub type).

    Generated stubs are immutable collections of MultiCallables. Reusing
    them avoids rebuilding those callables for every SDK request. A
    set_channel_factory() call atomically invalidates this cache together
    with the underlying channel cache.
    """
    key = (kind, stub_type)
    stub = _stub_cache.get(key, _CACHE_MISS)
    if stub is not _CACHE_MISS:
        return stub
    with _cache_lock:
        stub = _stub_cache.get(key, _CACHE_MISS)
        if stub is _CACHE_MISS:
            stub = stub_type(_channel(kind))
            _stub_cache[key] = stub
        return stub


def table_read_channel():
    return _channel("table_read")


def table_write_channel():
    return _channel("table_write")


def block_read_channel():
    return _channel("block_read")


def block_blockread_channel():
    return _channel("block_blockread")


def block_write_channel():
    return _channel("block_write")


def block_subscribe_channel():
    return _channel("block_subscribe")


def time_read_channel():
    return _channel("time_read")


def time_write_channel():
    return _channel("time_write")


def time_meta_channel():
    return _channel("time_meta")


def table_meta_channel():
    return _channel("table_meta")


def block_meta_channel():
    return _channel("block_meta")


def table_scan_channel():
    return _channel("table_scan")
