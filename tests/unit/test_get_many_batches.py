"""get_many splits a long id list into requests the server accepts (at most 1000 ids each)."""

import pytest

from blockdb._grpc_client.blockdb import table as real_table

LIMIT = real_table.MAX_BATCH_READ_IDS


class _Resp:
    def __init__(self, rows, found):
        self.result = rows
        self.found = found


class _Stub:
    """Answers every batch read like the server: a row for each even id, a miss for each odd one,
    and a rejection for a request over the cap."""

    def __init__(self, fail_on_call=None):
        self.requests = []
        self.fail_on_call = fail_on_call

    def _answer(self, req, ids):
        self.requests.append(req)
        if len(ids) > LIMIT:
            raise AssertionError(f"sent {len(ids)} ids in one request, the server takes {LIMIT}")
        if self.fail_on_call == len(self.requests):
            raise RuntimeError("chunk failed")
        found = [int(i) % 2 == 0 for i in ids]
        return _Resp([{"id": i} for i, hit in zip(ids, found) if hit], found)

    def BatchGetRows(self, req):
        return self._answer(req, [v.string_value for v in req.row_ids])

    def BatchGetEvents(self, req):
        return self._answer(req, [v.string_value for v in req.event_ids])

    def BatchGetStates(self, req):
        return self._answer(req, [v.string_value for v in req.state_ids])

    def BatchGetValues(self, req):
        return self._answer(req, list(req.row_ids))


READS = {
    "rows": lambda ids: real_table.batch_get_rows("db.n", ids),
    "events": lambda ids: real_table.batch_get_events("db.e", ids, "0xb"),
    "states": lambda ids: real_table.batch_get_states("db.s", ids, "0xb"),
    "values": lambda ids: real_table.batch_get_values("db.t", ids, "2026-10-12T00:00:00Z"),
}


@pytest.fixture
def stub(monkeypatch):
    s = _Stub()
    monkeypatch.setattr(real_table.connection, "get_stub", lambda kind, cls: s)
    monkeypatch.setattr(real_table._serde, "resultset_to_rows", lambda rs: rs)
    return s


def _expected(ids):
    return [{"id": i} if int(i) % 2 == 0 else None for i in ids]


@pytest.mark.parametrize("read", READS.values(), ids=READS.keys())
@pytest.mark.parametrize("count,requests", [(1, 1), (LIMIT, 1), (LIMIT + 1, 2), (2 * LIMIT + 7, 3)])
def test_a_long_list_is_split_and_joined_in_order(stub, read, count, requests):
    ids = [str(i) for i in range(count)]

    assert read(ids) == _expected(ids)
    assert len(stub.requests) == requests


@pytest.mark.parametrize("read", READS.values(), ids=READS.keys())
def test_an_empty_list_sends_nothing(stub, read):
    assert read([]) == []
    assert stub.requests == []


@pytest.mark.parametrize("read", READS.values(), ids=READS.keys())
def test_a_generator_is_read_once(stub, read):
    ids = (str(i) for i in range(LIMIT + 1))

    assert read(ids) == _expected([str(i) for i in range(LIMIT + 1)])


def test_every_chunk_carries_the_same_anchor(stub):
    real_table.batch_get_states("db.s", [str(i) for i in range(LIMIT + 1)], "0xanchor")

    assert [r.block_id for r in stub.requests] == ["0xanchor", "0xanchor"]
    assert [r.table_id for r in stub.requests] == ["db.s", "db.s"]


def test_every_chunk_carries_the_same_time_bucket(stub):
    real_table.batch_get_values("db.t", [str(i) for i in range(LIMIT + 1)], "2026-10-12T00:00:00Z")

    assert [r.time_at for r in stub.requests] == ["2026-10-12T00:00:00Z"] * 2


def test_a_failed_chunk_fails_the_whole_call(stub):
    """No partial answer: the ids of the failed chunk would otherwise read back as misses."""
    stub.fail_on_call = 2

    with pytest.raises(RuntimeError, match="chunk failed"):
        real_table.batch_get_rows("db.n", [str(i) for i in range(LIMIT + 1)])
