"""batch.commit_write_job 的重试：上传完以后的 commit 遇到一次抖动不再把整次上传作废。

服务端（blockdb pkg/blockdb/batchwrite/service.go CommitWriteJob）对同一个 job 重复 commit 是安全的：
已经 submitted 的 job 会重新核对对象后照常返回。重试时如果发现第一次其实已经落地、导入程序已经接手，
服务端回 FAILED_PRECONDITION "... in state running"，这也算 commit 成功。
"""

import sys
from pathlib import Path

import grpc
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from blockdb._grpc_client.blockdb import batch  # noqa: E402


class FakeRpcError(grpc.RpcError):
    def __init__(self, code, details=""):
        self._code, self._details = code, details

    def code(self):
        return self._code

    def details(self):
        return self._details


UNAVAILABLE = FakeRpcError(grpc.StatusCode.UNAVAILABLE, "connection reset")


def in_state(state):
    return FakeRpcError(grpc.StatusCode.FAILED_PRECONDITION,
                        f"cannot commit batch write job j1 in state {state}")


class Resp:
    job_id = "j1"


@pytest.fixture
def commits(monkeypatch):
    """Script the CommitWriteJob answers; returns (script, calls, slept)."""
    script, calls, slept = [], [], []

    class Stub:
        def CommitWriteJob(self, req):
            calls.append(req)
            step = script.pop(0)
            if isinstance(step, Exception):
                raise step
            return step

    monkeypatch.setattr(batch, "_stub", lambda: Stub())
    monkeypatch.setattr(batch.time, "sleep", slept.append)
    return script, calls, slept


def test_a_blip_is_retried(commits):
    script, calls, slept = commits
    script.extend([UNAVAILABLE, UNAVAILABLE, Resp()])
    assert batch.commit_write_job("demo.t", "j1", 10) == "j1"
    assert len(calls) == 3 and len(slept) == 2


def test_a_commit_that_landed_before_its_answer_was_lost_counts_as_done(commits):
    script, calls, _ = commits
    script.extend([UNAVAILABLE, in_state("running")])
    assert batch.commit_write_job("demo.t", "j1", 10) == "j1"
    assert len(calls) == 2


@pytest.mark.parametrize("state", ["expired", "cancelled"])
def test_a_job_that_is_gone_still_raises(commits, state):
    script, _, _ = commits
    script.extend([UNAVAILABLE, in_state(state)])
    with pytest.raises(grpc.RpcError) as info:
        batch.commit_write_job("demo.t", "j1", 10)
    assert info.value.code() == grpc.StatusCode.FAILED_PRECONDITION


def test_a_wrong_state_on_the_first_attempt_is_not_mistaken_for_success(commits):
    """Without a lost answer before it, "in state running" is not ours to explain away."""
    script, calls, _ = commits
    script.append(in_state("running"))
    with pytest.raises(grpc.RpcError):
        batch.commit_write_job("demo.t", "j1", 10)
    assert len(calls) == 1


def test_a_real_error_raises_at_once(commits):
    script, calls, slept = commits
    script.append(FakeRpcError(grpc.StatusCode.INVALID_ARGUMENT, "file.row_count exceeds"))
    with pytest.raises(grpc.RpcError):
        batch.commit_write_job("demo.t", "j1", 10)
    assert len(calls) == 1 and slept == []


def test_gives_up_after_the_last_attempt(commits):
    script, calls, _ = commits
    script.extend([UNAVAILABLE] * batch._COMMIT_ATTEMPTS)
    with pytest.raises(grpc.RpcError) as info:
        batch.commit_write_job("demo.t", "j1", 10)
    assert info.value.code() == grpc.StatusCode.UNAVAILABLE
    assert len(calls) == batch._COMMIT_ATTEMPTS
