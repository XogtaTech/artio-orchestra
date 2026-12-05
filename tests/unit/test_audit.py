from datetime import datetime, timezone

import pytest

from artio_orchestra_master.audit import PostgresAuditStore


def test_audit_records_survive_reopen_and_are_project_scoped(postgres_dsn) -> None:
    store = PostgresAuditStore(postgres_dsn)
    created = store.record(
        "request-1",
        "operator@example.com",
        "finance",
        "POST",
        "/projects/finance/jobs",
        201,
    )
    store.record(
        "request-2",
        "other@example.com",
        "marketing",
        "PUT",
        "/projects/marketing/resources/slots",
        200,
    )
    store.close()

    reopened = PostgresAuditStore(postgres_dsn)
    records = reopened.list_for_project("finance")

    assert records == [created]
    assert reopened.list_for_project("marketing")[0].request_id == "request-2"
    reopened.close()


def test_purge_before_removes_old_records_in_bounded_batches(postgres_dsn) -> None:
    store = PostgresAuditStore(postgres_dsn)
    old = store.record("request-old", "alice", "finance", "GET", "/old", 200)
    recent = store.record("request-recent", "alice", "finance", "GET", "/recent", 200)

    assert store.purge_before(recent.occurred_at, limit=1) == 1
    assert store.list_for_project("finance") == [recent]
    assert old not in store.list_for_project("finance")


def test_purge_before_requires_aware_cutoff_and_positive_limit(postgres_dsn) -> None:
    store = PostgresAuditStore(postgres_dsn)

    with pytest.raises(ValueError, match="timezone-aware"):
        store.purge_before(datetime(2026, 7, 30))
    with pytest.raises(ValueError, match="positive"):
        store.purge_before(datetime(2026, 7, 30, tzinfo=timezone.utc), limit=0)
