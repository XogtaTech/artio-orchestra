from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from artio_orchestra_master.retention import (
    MasterRetentionCoordinator,
    RetentionPolicy,
    RetentionReport,
    PostgresRetentionMetrics,
)
from artio_orchestra_master.audit import PostgresAuditStore
from tests.unit.test_audit_chain import _tamper


class PurgeStore:
    def __init__(self, methods):
        self.calls = []
        self._methods = methods

    def __getattr__(self, name):
        if name not in self._methods:
            raise AttributeError(name)

        def purge(cutoff, limit):
            self.calls.append((name, cutoff, limit))
            return len(self.calls)

        return purge


def test_coordinator_purges_the_audit_log_on_its_own_cutoff_and_the_rest_on_another() -> None:
    state = PurgeStore(("purge_runs", "purge_consumed_events", "purge_released_reservations"))
    dispatch = PurgeStore(("purge_sent",))
    notifications = PurgeStore(("purge_sent",))
    audit = PurgeStore(("purge_before",))
    coordinator = MasterRetentionCoordinator(
        RetentionPolicy(terminal_days=30, audit_days=365, purge_interval_seconds=120, batch_size=7),
        state_store=state,
        dispatch_outbox=dispatch,
        notification_outbox=notifications,
        audit_store=audit,
    )
    now = datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc)

    report = coordinator.run_once(now)

    expected_cutoff = datetime(2026, 6, 30, 12, 0, tzinfo=timezone.utc)
    assert report.total == 9
    assert report.purged == {
        "scheduler_runs": 1,
        "scheduler_events": 2,
        "resource_reservations": 3,
        "dispatch_outbox": 1,
        "notification_outbox": 1,
        "audit_records": 1,
    }
    assert all(call[1:] == (expected_cutoff, 7) for call in state.calls)
    assert dispatch.calls == [("purge_sent", expected_cutoff, 7)]
    assert notifications.calls == [("purge_sent", expected_cutoff, 7)]
    assert audit.calls == [("purge_before", datetime(2025, 7, 30, 12, 0, tzinfo=timezone.utc), 7)]
    assert coordinator.purge_interval_seconds == 120


def test_retention_policy_and_run_time_require_valid_values() -> None:
    with pytest.raises(ValueError, match="retention days"):
        RetentionPolicy(terminal_days=0)
    for days in (0, -1):
        with pytest.raises(ValueError, match="audit retention days"):
            RetentionPolicy(audit_days=days)
    with pytest.raises(ValueError, match="purge interval"):
        RetentionPolicy(purge_interval_seconds=0)
    with pytest.raises(ValueError, match="batch size"):
        RetentionPolicy(batch_size=0)

    coordinator = MasterRetentionCoordinator(RetentionPolicy())
    with pytest.raises(ValueError, match="timezone-aware"):
        coordinator.run_once(datetime(2026, 7, 30))


def test_postgres_retention_metrics_accumulate_and_render(postgres_dsn) -> None:
    metrics = PostgresRetentionMetrics(postgres_dsn)
    at = datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc)

    metrics.record(RetentionReport({"scheduler_runs": 3}), at)
    metrics.record(RetentionReport({"scheduler_runs": 2}), at)
    metrics.record_failure(at)

    rendered = metrics.prometheus()
    assert "artio_orchestra_retention_runs_total 2" in rendered
    assert "artio_orchestra_retention_rows_purged_total 5" in rendered
    assert "artio_orchestra_retention_rows_purged_total_scheduler_runs 5" in rendered
    assert "artio_orchestra_retention_failures_total 1" in rendered
    assert "artio_orchestra_retention_last_run_timestamp_seconds " in rendered


@pytest.mark.parametrize(("run_days", "audit_days"), ((30, 365), (400, 7)))
def test_each_setting_moves_only_its_own_cutoff(run_days, audit_days) -> None:
    state = PurgeStore(("purge_runs", "purge_consumed_events", "purge_released_reservations"))
    audit = PurgeStore(("purge_before",))
    now = datetime(2026, 7, 30, tzinfo=timezone.utc)
    MasterRetentionCoordinator(
        RetentionPolicy(terminal_days=run_days, audit_days=audit_days),
        state_store=state, audit_store=audit,
    ).run_once(now)
    assert {call[1] for call in state.calls} == {now - timedelta(days=run_days)}
    assert {call[1] for call in audit.calls} == {now - timedelta(days=audit_days)}


def test_a_period_longer_than_the_calendar_purges_nothing() -> None:
    audit = PurgeStore(("purge_before",))
    for days in (1_000_000, 10**12):
        MasterRetentionCoordinator(
            RetentionPolicy(audit_days=days), audit_store=audit
        ).run_once(datetime(2026, 7, 30, tzinfo=timezone.utc))
    assert {call[1] for call in audit.calls} == {datetime.min.replace(tzinfo=timezone.utc)}


def test_an_audit_backlog_drains_in_batches_and_brings_the_next_run_forward(monkeypatch) -> None:
    import artio_orchestra_master.retention as retention

    class Audit:
        def __init__(self, overdue):
            self.overdue, self.batches = overdue, []

        def purge_before(self, cutoff, limit):
            count = min(limit, self.overdue)
            self.overdue -= count
            self.batches.append(count)
            return count

    clock = iter(range(1000))
    monkeypatch.setattr(retention, "monotonic", lambda: next(clock) * 0.4)  # three batches a run
    state = PurgeStore(("purge_runs", "purge_consumed_events", "purge_released_reservations"))
    audit = Audit(45)
    coordinator = MasterRetentionCoordinator(
        RetentionPolicy(batch_size=10), state_store=state, audit_store=audit)
    now = datetime(2026, 7, 30, tzinfo=timezone.utc)

    assert coordinator.run_once(now).purged["audit_records"] == 30
    assert coordinator.purge_interval_seconds == 10
    # The early run is for the audit log alone.
    assert coordinator.run_once(now + timedelta(seconds=10)).purged == {"audit_records": 15}
    assert audit.batches == [10, 10, 10, 10, 5]
    assert coordinator.purge_interval_seconds == 3600
    assert len(state.calls) == 3
    coordinator.run_once(now + timedelta(hours=1))
    assert len(state.calls) == 6


def test_a_purge_at_the_audit_boundary_leaves_a_verifiable_chain(postgres_dsn) -> None:
    store = PostgresAuditStore(postgres_dsn)
    now = datetime.now(timezone.utc)
    with psycopg.connect(postgres_dsn) as connection:
        for minutes in (-2, -1, 1, 2):  # either side of 365 days ago
            connection.execute(
                "INSERT INTO operator_audit_records (audit_id, request_id, occurred_at, operator_id, "
                "project_id, method, path, status_code) "
                "VALUES (%s, 'r', %s, 'alice', 'finance', 'POST', '/', 201)",
                (str(minutes), (now - timedelta(days=365) + timedelta(minutes=minutes)).isoformat()))
    recent = store.record("r", "alice", "finance", "POST", "/", 201)
    coordinator = MasterRetentionCoordinator(RetentionPolicy(batch_size=1), audit_store=store)

    assert coordinator.run_once(now).purged == {"audit_records": 2}
    assert [r.audit_id for r in store.list_for_project("finance")] == [recent.audit_id, "2", "1"]
    result = store.verify("finance")
    assert result.ok, result.error
    assert (result.records, result.purged_through, result.last_sequence) == (3, 2, 5)
    _tamper(postgres_dsn, "DELETE FROM operator_audit_records WHERE audit_id = '1'")
    assert "record 3 is missing" in store.verify("finance").error
