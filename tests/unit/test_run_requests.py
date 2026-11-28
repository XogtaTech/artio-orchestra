from datetime import datetime, timezone

import pytest

from artio_orchestra_master.run_requests import RunRequest, SQLiteRunRequestStore


def test_run_request_claim_survives_reopen_and_can_retry(tmp_path) -> None:
    database = tmp_path / "master.db"
    value = RunRequest(
        "request-1",
        "finance",
        "daily-ledger",
        "operator@example.com",
        datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc),
    )
    store = SQLiteRunRequestStore(database)
    assert store.enqueue(value) == value
    assert store.enqueue(value) == value
    assert store.claim(value.request_id) is True
    store.close()

    reopened = SQLiteRunRequestStore(database)
    assert reopened.pending() == [value]
    assert reopened.claim(value.request_id) is True
    reopened.complete(value.request_id, "message-1", "correlation-1")
    assert reopened.pending() == []
    with pytest.raises(ValueError, match="not active"):
        reopened.complete(value.request_id, "message-1", "correlation-1")


def test_run_request_id_cannot_change_ownership() -> None:
    store = SQLiteRunRequestStore()
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    store.enqueue(RunRequest("request-1", "finance", "job-a", "alice", at))

    with pytest.raises(ValueError, match="already exists"):
        store.enqueue(RunRequest("request-1", "finance", "job-b", "bob", at))


def test_run_request_status_is_project_scoped_and_includes_dispatch_identity() -> None:
    store = SQLiteRunRequestStore()
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    store.enqueue(RunRequest("request-1", "finance", "job-a", "alice", at))
    store.enqueue(RunRequest("request-2", "marketing", "job-b", "bob", at))
    store.claim("request-1")
    store.complete("request-1", "message-1", "correlation-1")

    records = store.list_for_project("finance")

    assert len(records) == 1
    assert records[0].status == "DISPATCHED"
    assert records[0].message_id == "message-1"
    assert records[0].correlation_id == "correlation-1"
    assert records[0].dispatched_at is not None


def test_only_pending_run_request_can_be_cancelled() -> None:
    store = SQLiteRunRequestStore()
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    store.enqueue(RunRequest("pending", "finance", "job-a", "alice", at))
    store.enqueue(RunRequest("claimed", "finance", "job-a", "alice", at))
    store.claim("claimed")

    store.cancel("finance", "pending")

    statuses = {item.request_id: item.status for item in store.list_for_project("finance")}
    assert statuses["pending"] == "CANCELLED"
    assert [item.request_id for item in store.pending()] == ["claimed"]
    with pytest.raises(ValueError, match="CLAIMED"):
        store.cancel("finance", "claimed")
    with pytest.raises(KeyError, match="unknown"):
        store.cancel("marketing", "pending")