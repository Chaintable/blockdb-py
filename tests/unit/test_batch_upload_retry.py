"""batch.upload retries 5xx and connection errors and raises a 4xx at once. Uses a real local
HTTP server."""

import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from blockdb._grpc_client.blockdb import batch  # noqa: E402


def serve(statuses):
    """Answer PUTs with `statuses` in turn; returns (url, the bodies received, a shutdown function)."""
    bodies = []
    it = iter(statuses)

    class H(BaseHTTPRequestHandler):
        def do_PUT(self):
            bodies.append(self.rfile.read(int(self.headers["Content-Length"])))
            code = next(it)
            self.send_response(code)
            body = b"<Error><Code>SlowDown</Code></Error>" if code >= 400 else b""
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return f"http://127.0.0.1:{srv.server_address[1]}/obj", bodies, srv.shutdown


@pytest.fixture(autouse=True)
def no_sleep(monkeypatch):
    slept = []
    monkeypatch.setattr(batch.time, "sleep", slept.append)
    return slept


def test_503_is_retried_until_success(no_sleep):
    url, bodies, stop = serve([503, 503, 200])
    try:
        batch.upload(url, b"payload")
    finally:
        stop()
    assert bodies == [b"payload"] * 3
    assert len(no_sleep) == 2


def test_403_raises_at_once(no_sleep):
    url, bodies, stop = serve([403])
    try:
        with pytest.raises(RuntimeError, match="HTTP 403"):
            batch.upload(url, b"x")
    finally:
        stop()
    assert len(bodies) == 1 and no_sleep == []


def test_gives_up_after_the_attempts(no_sleep):
    url, bodies, stop = serve([503] * batch._UPLOAD_ATTEMPTS)
    try:
        with pytest.raises(RuntimeError, match="HTTP 503"):
            batch.upload(url, b"x")
    finally:
        stop()
    assert len(bodies) == batch._UPLOAD_ATTEMPTS


def test_connection_refused_is_retried(no_sleep):
    import socket
    s = socket.socket()
    s.bind(("127.0.0.1", 0))
    port = s.getsockname()[1]
    s.close()  # nobody listening -> connection refused
    with pytest.raises(RuntimeError, match="upload failed"):
        batch.upload(f"http://127.0.0.1:{port}/obj", b"x")
    assert len(no_sleep) == batch._UPLOAD_ATTEMPTS - 1


def test_stops_retrying_near_the_signature_expiry(monkeypatch, no_sleep):
    clock = iter([0.0, batch._UPLOAD_RETRY_WINDOW_S])  # past the window after the first failure
    monkeypatch.setattr(batch.time, "monotonic", lambda: next(clock))
    url, bodies, stop = serve([503, 200])
    try:
        with pytest.raises(RuntimeError, match="HTTP 503"):
            batch.upload(url, b"x")
    finally:
        stop()
    assert len(bodies) == 1


def test_final_failure_names_the_table_and_what_to_do(no_sleep):
    url, bodies, stop = serve([403])
    try:
        with pytest.raises(RuntimeError) as info:
            batch.upload(url, b"x", "demo.records")
    finally:
        stop()
    assert str(info.value).startswith("batch_write() upload for demo.records failed: HTTP 403")
    assert str(info.value).endswith("nothing was written; calling batch_write() again starts a "
                                    "new upload")
