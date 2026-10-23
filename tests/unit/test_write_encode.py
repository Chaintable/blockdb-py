"""The fast write encoders must produce what the plain protobuf path does; uploading the
bytearray sends the same bytes."""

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
    {"a": 1, "b": "x", "c": None, "d": [1, {"k": "é"}], "e": True, "f": 1.5, "g": b"\x00\x01",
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
    assert payload[0] == old[0]  # one row under 128 bytes: the first byte is its length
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


# ---------- ints outside int64 ----------

BIG = 4043982044925209426729  # a WETH reserve in wei: fits UINT256, not int64


def test_py_to_value_sends_an_int_outside_int64_as_a_decimal_string():
    for v in (BIG, (1 << 63), -(1 << 63) - 1, (1 << 256) - 1):
        val = _serde.py_to_value(v)
        assert val.WhichOneof("kind") == "string_value"
        assert val.string_value == str(v)


def test_py_to_value_keeps_int64_ints_as_int_value():
    for v in (0, 2000000, (1 << 63) - 1, -(1 << 63)):
        val = _serde.py_to_value(v)
        assert val.WhichOneof("kind") == "int_value"
        assert val.int_value == v


def test_row_writes_put_a_big_int_in_string_value():
    req = table_pb2.UpsertRowsRequest()
    _serde.add_writerows(req.rows, [{"id": "p", "reserve_weth": BIG, "n": 5}])
    fields = req.rows[0].fields
    assert fields["reserve_weth"].string_value == str(BIG)
    assert fields["n"].int_value == 5


def test_add_writerows_matches_py_to_value_for_big_ints():
    req = table_pb2.UpsertRowsRequest()
    _serde.add_writerows(req.rows, [{"v": BIG}])
    assert req.rows[0].fields["v"] == _serde.py_to_value(BIG)


def test_bundle_encode_round_trips_a_big_int_as_string():
    payload, n = batch.encode_rows([{"id": "p", "reserve_weth": BIG}])
    assert n == 1
    row = common_pb2.WriteRow()
    length, pos = 0, 0
    shift = 0
    while True:
        b = payload[pos]; pos += 1
        length |= (b & 0x7F) << shift; shift += 7
        if not b & 0x80:
            break
    row.ParseFromString(bytes(payload[pos:pos + length]))
    assert row.fields["reserve_weth"].string_value == str(BIG)


def test_bool_is_still_a_bool():
    assert _serde.py_to_value(True).WhichOneof("kind") == "bool_value"
