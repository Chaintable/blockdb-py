"""写入编码提速：结果须与旧写法一致；bytearray 上传内容不变。"""

import sys
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blockdb._grpc_client  # noqa: E402,F401
import common_pb2  # noqa: E402
import block_pb2  # noqa: E402
import table_pb2  # noqa: E402
import time_pb2  # noqa: E402

from blockdb._grpc_client.blockdb import _serde, batch  # noqa: E402

ROWS = [
    {"a": 1, "b": "x", "c": None, "d": [1, {"k": "中"}], "e": True, "f": 1.5, "g": b"\x00\x01",
     "h": -5, "i": {"n": 1}, "j": "", "k": 0, "l": False},
    {"z": 2, "a": 3},
    {},
]


def _old_encode_rows(rows):
    buf = bytearray()
    row_pb = common_pb2.WriteRow()
    for row in rows:
        row_pb.Clear()
        for key, value in row.items():
            row_pb.fields[key].CopyFrom(_serde.py_to_value(value))
        payload = row_pb.SerializeToString()
        buf += batch._varint(len(payload))
        buf += payload
    return bytes(buf)


def test_encode_rows_same_bytes_as_before():
    payload, n = batch.encode_rows(ROWS)
    assert n == 3
    assert isinstance(payload, bytearray)
    assert payload == _old_encode_rows(ROWS)


def test_encode_rows_generator_input():
    payload, n = batch.encode_rows(r for r in ROWS)
    assert n == 3 and payload == _old_encode_rows(ROWS)


def test_request_builders_same_message_as_before():
    for req_type, kw in ((table_pb2.UpsertRowsRequest, {"table_id": "t"}),
                         (block_pb2.UpsertBlockRequest, {"table_id": "t", "block_id": "0x1"}),
                         (time_pb2.UpsertTimeRowsRequest, {"table_id": "t", "time_at": "2026-01-01T00:00:00Z"})):
        old = req_type(rows=_serde.rows_to_writerows(ROWS), **kw)
        new = req_type(**kw)
        _serde.add_writerows(new.rows, ROWS)
        assert old == new
        assert old.SerializeToString(deterministic=True) == new.SerializeToString(deterministic=True)


def test_add_writerows_rejects_bad_type_like_before():
    import pytest
    with pytest.raises(TypeError):
        _serde.add_writerows(table_pb2.UpsertRowsRequest().rows, [{"a": object()}])


def test_time_rows_return_bytearray_same_content():
    rows = [{"id": "a", "time_at": "2026-01-01T00:00:00Z", "value": 1.5}]
    payload, n = batch.encode_time_rows(rows)
    assert n == 1 and isinstance(payload, bytearray)
    old = _old_encode_rows(rows)
    assert payload[0] == old[0]  # 单行 <128 字节：首字节就是长度
    a, b = common_pb2.WriteRow(), common_pb2.WriteRow()
    a.ParseFromString(bytes(payload[1:]))
    b.ParseFromString(old[1:])
    assert a == b


def test_bytearray_upload_arrives_intact():
    got = []

    class H(BaseHTTPRequestHandler):
        def do_PUT(self):
            got.append((self.headers["Content-Length"],
                        self.rfile.read(int(self.headers["Content-Length"]))))
            self.send_response(200)
            self.send_header("Content-Length", "0")
            self.end_headers()

        def log_message(self, *a):
            pass

    srv = HTTPServer(("127.0.0.1", 0), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    try:
        payload, _ = batch.encode_rows(ROWS * 1000)
        batch.upload(f"http://127.0.0.1:{srv.server_address[1]}/o", payload)
    finally:
        srv.shutdown()
    assert got == [(str(len(payload)), bytes(payload))]
