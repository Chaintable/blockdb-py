"""Adapt a serialized google.rpc.Status from a transport that owns the RPC."""

import grpc
from google.protobuf.message import DecodeError

import rpc_status_pb2

_ERROR_CODES = {code.value[0]: code for code in grpc.StatusCode if code != grpc.StatusCode.OK}


class ForwardedRpcError(grpc.RpcError):
    """A failed RPC made outside the SDK's channel and retry loop."""

    @classmethod
    def from_status(cls, raw):
        """Return None for a missing, invalid or successful status."""
        if not isinstance(raw, bytes):
            return None
        try:
            status = rpc_status_pb2.RpcStatus.FromString(raw)
        except (DecodeError, UnicodeDecodeError):
            return None
        code = _ERROR_CODES.get(status.code)
        if code is None:
            return None
        return cls(code, status.message, raw if status.details else None)

    def __init__(self, code, message, raw):
        super().__init__(message)
        self._code = code
        self._metadata = (("grpc-status-details-bin", raw),) if raw else ()

    def code(self):
        return self._code

    def details(self):
        return self.args[0]

    def trailing_metadata(self):
        return self._metadata
