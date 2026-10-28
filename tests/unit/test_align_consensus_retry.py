"""The aligner's consensus-height lookup survives a blockdb blip.

It runs inside `listen()`; a single UNAVAILABLE from a restarting node used to escape the
subscription as a raw gRPC traceback. A transient failure is now retried; anything else, or a
failure that outlasts the retries, still raises.
"""

import sys
from pathlib import Path

import grpc
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import blockdb._block_table._align as aligned_module  # noqa: E402


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details=""):
        self._code, self._details = code, details

    def code(self):
        return self._code

    def details(self):
        return self._details


UNAVAILABLE = FakeRpcError(grpc.StatusCode.UNAVAILABLE, "connect: connection refused")


@pytest.fixture
def slept(monkeypatch):
    waits = []
    monkeypatch.setattr(aligned_module.time, "sleep", waits.append)
    return waits


def lookup_failing(monkeypatch, failures, answer=1234):
    """get_consensus_height raises each error in `failures` once, then answers."""
    calls = []

    def fake(name):
        calls.append(name)
        if len(calls) <= len(failures):
            raise failures[len(calls) - 1]
        return answer

    monkeypatch.setattr(aligned_module, "get_consensus_height", fake)
    return calls


def test_a_transient_failure_is_retried(monkeypatch, slept, capsys):
    calls = lookup_failing(monkeypatch, [UNAVAILABLE, UNAVAILABLE])
    assert aligned_module._query_consensus_height("chain.trace.eth") == 1234
    assert len(calls) == 3
    assert len(slept) == 2 and slept[1] > slept[0] / 2
    err = capsys.readouterr().err
    assert "consensus height of chain.trace.eth failed (UNAVAILABLE)" in err


def test_deadline_exceeded_is_transient_too(monkeypatch, slept):
    calls = lookup_failing(monkeypatch, [FakeRpcError(grpc.StatusCode.DEADLINE_EXCEEDED)])
    assert aligned_module._query_consensus_height("t") == 1234
    assert len(calls) == 2


def test_a_non_transient_failure_raises_at_once(monkeypatch, slept):
    denied = FakeRpcError(grpc.StatusCode.PERMISSION_DENIED, "no access")
    calls = lookup_failing(monkeypatch, [denied])
    with pytest.raises(grpc.RpcError) as info:
        aligned_module._query_consensus_height("t")
    assert info.value is denied
    assert len(calls) == 1 and slept == []


def test_it_gives_up_after_the_last_attempt(monkeypatch, slept):
    attempts = aligned_module._CONSENSUS_ATTEMPTS
    calls = lookup_failing(monkeypatch, [UNAVAILABLE] * attempts)
    with pytest.raises(grpc.RpcError):
        aligned_module._query_consensus_height("t")
    assert len(calls) == attempts
    assert len(slept) == attempts - 1


def test_the_zero_translation_still_applies_after_a_retry(monkeypatch, slept):
    lookup_failing(monkeypatch, [UNAVAILABLE], answer=0)
    monkeypatch.setattr(aligned_module, "_start_height", lambda name: 1000)
    assert aligned_module._query_consensus_height("t") == 999
