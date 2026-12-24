from datetime import datetime, timedelta, timezone

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from artio_orchestra_master.retention import (
    MasterRetentionCoordinator,
    RetentionPolicy,
    RetentionReport,
    PostgresRetentionMetrics,
)
from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
from artio_orchestra_kafka.postgres_bus import PostgresBus
from artio_orchestra_kafka.postgres_retry import PostgresConsumerRetryStore
from artio_orchestra_master.audit import PostgresAuditStore
from artio_orchestra_master.dispatch_outbox import PostgresDispatchOutbox
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from tests.unit.test_audit_chain import _tamper

STATE_PURGES = (
    "purge_runs", "purge_orphaned_attempts", "purge_consumed_events", "purge_released_reservations")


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
    state = PurgeStore(STATE_PURGES)
    dispatch = PurgeStore(("purge_sent",))
    notifications = PurgeStore(("purge_sent",))
    bus = PurgeStore(("purge_consumed_before",))
    audit = PurgeStore(("purge_before",))
    coordinator = MasterRetentionCoordinator(
        RetentionPolicy(terminal_days=30, audit_days=365, purge_interval_seconds=120, batch_size=7),
        state_store=state,
        dispatch_outbox=dispatch,
        notification_outbox=notifications,
        audit_store=audit,
        message_bus=bus,
    )
    now = datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc)

    report = coordinator.run_once(now)

    expected_cutoff = datetime(2026, 6, 30, 12, 0, tzinfo=timezone.utc)
    assert report.total == 14
    assert report.purged == {
        "scheduler_runs": 1,
        "scheduler_run_attempts": 2,
        "scheduler_events": 3,
        "resource_reservations": 4,
        "dispatch_outbox": 1,
        "notification_outbox": 1,
        "bus_messages": 1,
        "audit_records": 1,
    }
    assert all(call[1:] == (expected_cutoff, 7) for call in state.calls)
    assert dispatch.calls == [("purge_sent", expected_cutoff, 7)]
    assert notifications.calls == [("purge_sent", expected_cutoff, 7)]
    assert bus.calls == [("purge_consumed_before", expected_cutoff, 7)]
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
    state = PurgeStore(STATE_PURGES)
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
    import artio_orchestra_core.retention as retention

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
    state = PurgeStore(STATE_PURGES)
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
    assert len(state.calls) == 4
    coordinator.run_once(now + timedelta(hours=1))
    assert len(state.calls) == 8


def test_every_table_behind_gets_a_batch_in_turn_until_it_catches_up(monkeypatch) -> None:
    import artio_orchestra_core.retention as retention

    order = []

    class Table:
        def __init__(self, **overdue):
            self.overdue = overdue

        def __getattr__(self, name):
            if name not in self.overdue:
                raise AttributeError(name)

            def purge(cutoff, limit):
                count = min(limit, self.overdue[name])
                self.overdue[name] -= count
                order.append(name)
                return count

            return purge

    clock = iter(range(1000))
    monkeypatch.setattr(retention, "monotonic", lambda: next(clock) * 0.4)  # three passes a run
    coordinator = MasterRetentionCoordinator(
        RetentionPolicy(batch_size=10),
        state_store=Table(purge_runs=45, purge_orphaned_attempts=0, purge_consumed_events=5,
                          purge_released_reservations=20),
        dispatch_outbox=Table(purge_sent=31),
    )
    now = datetime(2026, 7, 30, tzinfo=timezone.utc)

    assert coordinator.run_once(now).purged == {
        "scheduler_runs": 30, "scheduler_run_attempts": 0, "scheduler_events": 5,
        "resource_reservations": 20, "dispatch_outbox": 30,
    }
    assert order[:5] == [*STATE_PURGES, "purge_sent"]
    assert coordinator.purge_interval_seconds == 10
    # The early run visits only the tables still behind.
    assert coordinator.run_once(now + timedelta(seconds=10)).purged == {
        "scheduler_runs": 15, "dispatch_outbox": 1}
    assert coordinator.purge_interval_seconds == 3600


def _overdue_rows(dsn) -> None:
    """Two overdue rows in every table the retention settings cover."""
    old = "2026-01-0{}T00:00:00+00:00"
    with psycopg.connect(dsn) as connection:
        for day in ("1", "2"):
            at = old.format(day)
            connection.execute(
                "INSERT INTO scheduler_runs (project_id, run_id, job_id, correlation_id, status, ended_at, "
                "metrics_json, outputs_json, artifact_refs_json, produced_datasets_json, "
                "downstream_signals_json, updated_at) "
                "VALUES ('p', %s, 'j', 'c', 'SUCCESS', %s, '{}', '{}', '[]', '[]', '[]', %s)", (day, at, at))
            connection.execute("INSERT INTO scheduler_events VALUES ('p', 'e', %s, %s, %s)", (day, at, at))
            connection.execute("INSERT INTO scheduler_event_consumptions VALUES ('p', %s, 'u', %s)", (day, at))
            connection.execute(
                "INSERT INTO scheduler_resource_reservations VALUES (%s, 'r', 'p', 'j', 1, %s, %s, %s)",
                (day, day, at, at))
            connection.execute(
                "INSERT INTO dispatch_outbox (dispatch_id, project_id, topic, message_key, message_value, "
                "created_at, status, sent_at) VALUES (%s, 'p', 't', 'k', '', %s, 'SENT', %s)", (day, at, at))
            connection.execute(
                "INSERT INTO notification_outbox (notification_id, project_id, channel, subject, message, "
                "created_at, status) VALUES (%s, 'p', 'c', 's', 'm', %s, 'SENT')", (day, at))
            connection.execute(
                "INSERT INTO agent_executions (message_id, run_id, runtime_type, started_at, status, completed_at) "
                "VALUES (%s, 'r', 'PYTHON', %s, 'COMPLETED', %s)", (day, at, at))
            connection.execute(
                "INSERT INTO scheduler_run_attempts (project_id, schedule_instance_id, attempt_id, "
                "attempt_number, status, updated_at) "
                "VALUES ('q', %s, %s, 0, 'SUCCESS', '2025-01-01T00:00:00+00:00')", (day, day))
            connection.execute(
                "INSERT INTO artio_orchestra_bus_messages (topic, key, payload, published_at) "
                "VALUES ('t', 'k', '', %s)", (at,))
            connection.execute("INSERT INTO agent_managed_results VALUES (%s, '{}', %s)", (day, at))
            connection.execute(
                "INSERT INTO agent_consumer_retries (consumer_group, topic, partition_id, offset_id, status, "
                "attempt_count, updated_at) VALUES ('g', 't', 0, %s, 'COMPLETED', 1, %s)", (day, at))
        connection.execute("INSERT INTO artio_orchestra_bus_offsets VALUES ('t', 'g', 1000)")


@pytest.mark.parametrize(("store", "purge", "table"), (
    (PostgresSchedulerStateStore, "purge_runs", "scheduler_runs"),
    (PostgresSchedulerStateStore, "purge_consumed_events", "scheduler_events"),
    (PostgresSchedulerStateStore, "purge_released_reservations", "scheduler_resource_reservations"),
    (PostgresDispatchOutbox, "purge_sent", "dispatch_outbox"),
    (PostgresNotificationOutbox, "purge_sent", "notification_outbox"),
    (PostgresExecutionStore, "purge_completed", "agent_executions"),
    (PostgresSchedulerStateStore, "purge_orphaned_attempts", "scheduler_run_attempts"),
    (PostgresBus, "purge_consumed_before", "artio_orchestra_bus_messages"),
    (PostgresManagedResultStore, "purge_completed", "agent_managed_results"),
    (PostgresConsumerRetryStore, "purge_completed", "agent_consumer_retries"),
))
def test_two_purges_at_once_take_different_rows(postgres_dsn, store, purge, table) -> None:
    for each in (PostgresSchedulerStateStore, PostgresDispatchOutbox, PostgresNotificationOutbox,
                 PostgresExecutionStore, PostgresManagedResultStore, PostgresConsumerRetryStore, PostgresBus):
        each(postgres_dsn)
    _overdue_rows(postgres_dsn)
    # The second waits at most two seconds for a lock, so a purge that queues
    # behind the first fails here instead of hanging.
    second = store(make_conninfo(
        postgres_dsn, options=conninfo_to_dict(postgres_dsn)["options"] + " -c lock_timeout=2000"))
    cutoff = datetime(2026, 7, 1, tzinfo=timezone.utc)
    with psycopg.connect(postgres_dsn) as first:
        # The first purge, mid-transaction: it has taken the oldest row.
        first.execute(sql.Composed([
            sql.SQL("DELETE FROM "), sql.Identifier(table),
            sql.SQL(" WHERE ctid = (SELECT min(ctid) FROM "), sql.Identifier(table), sql.SQL(")"),
        ]))
        assert getattr(second, purge)(cutoff, 1) == 1
    with psycopg.connect(postgres_dsn) as connection:
        left = sql.Composed([sql.SQL("SELECT count(*) FROM "), sql.Identifier(table)])
        assert connection.execute(left).fetchone()[0] == 0
        if table == "scheduler_events":
            assert connection.execute(
                "SELECT occurrence_id FROM scheduler_event_consumptions").fetchall() == [("1",)]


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
