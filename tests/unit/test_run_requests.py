from datetime import datetime, timezone

import pytest

from artio_orchestra_master.run_requests import RunRequest, PostgresRunRequestStore


def test_run_request_claim_survives_reopen_and_can_retry(postgres_dsn) -> None:
    value = RunRequest(
        "request-1",
        "finance",
        "daily-ledger",
        "operator@example.com",
        datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc),
    )
    store = PostgresRunRequestStore(postgres_dsn)
    assert store.enqueue(value) == value
    assert store.enqueue(value) == value
    assert store.claim(value.request_id) is True
    store.close()

    reopened = PostgresRunRequestStore(postgres_dsn)
    assert reopened.pending() == [value]
    # The first scheduler's claim is still within its lease, so it is not
    # taken; once the lease has run out, it is, which is the crash recovery.
    assert reopened.claim(value.request_id) is False
    assert reopened.claim(value.request_id, lease_seconds=0) is True
    reopened.complete(value.request_id, "message-1", "correlation-1")
    assert reopened.pending() == []
    with pytest.raises(ValueError, match="not active"):
        reopened.complete(value.request_id, "message-1", "correlation-1")


def test_run_request_id_cannot_change_ownership(postgres_dsn) -> None:
    store = PostgresRunRequestStore(postgres_dsn)
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    store.enqueue(RunRequest("request-1", "finance", "job-a", "alice", at))

    with pytest.raises(ValueError, match="already exists"):
        store.enqueue(RunRequest("request-1", "finance", "job-b", "bob", at))


def test_run_request_status_is_project_scoped_and_includes_dispatch_identity(postgres_dsn) -> None:
    store = PostgresRunRequestStore(postgres_dsn)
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


def test_only_pending_run_request_can_be_cancelled(postgres_dsn) -> None:
    store = PostgresRunRequestStore(postgres_dsn)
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


def test_a_live_claim_is_not_taken_by_another_scheduler(postgres_dsn) -> None:
    # Two schedulers can briefly evaluate the same unit during a hand-over;
    # only one may hold a request, or both dispatch it.
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    first = PostgresRunRequestStore(postgres_dsn)
    second = PostgresRunRequestStore(postgres_dsn)
    first.enqueue(RunRequest("request-1", "finance", "job-a", "alice", at))

    assert first.claim("request-1") is True
    assert second.claim("request-1") is False
    first.complete("request-1", "message-1", "correlation-1")
    assert second.claim("request-1", lease_seconds=0) is False
