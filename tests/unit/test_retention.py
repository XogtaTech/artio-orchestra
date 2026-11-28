from datetime import datetime, timezone

import pytest

from artio_orchestra_master.retention import (
    MasterRetentionCoordinator,
    RetentionPolicy,
    RetentionReport,
    SQLiteRetentionMetrics,
)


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


def test_coordinator_purges_attached_domains_with_one_cutoff() -> None:
    state = PurgeStore(("purge_runs", "purge_consumed_events", "purge_released_reservations"))
    dispatch = PurgeStore(("purge_sent",))
    notifications = PurgeStore(("purge_sent",))
    audit = PurgeStore(("purge_before",))
    coordinator = MasterRetentionCoordinator(
        RetentionPolicy(terminal_days=30, purge_interval_seconds=120, batch_size=7),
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
    assert audit.calls == [("purge_before", expected_cutoff, 7)]
    assert coordinator.purge_interval_seconds == 120


def test_retention_policy_and_run_time_require_valid_values() -> None:
    with pytest.raises(ValueError, match="retention days"):
        RetentionPolicy(terminal_days=0)
    with pytest.raises(ValueError, match="purge interval"):
        RetentionPolicy(purge_interval_seconds=0)
    with pytest.raises(ValueError, match="batch size"):
        RetentionPolicy(batch_size=0)

    coordinator = MasterRetentionCoordinator(RetentionPolicy())
    with pytest.raises(ValueError, match="timezone-aware"):
        coordinator.run_once(datetime(2026, 7, 30))


def test_sqlite_retention_metrics_accumulate_and_render(tmp_path) -> None:
    metrics = SQLiteRetentionMetrics(tmp_path / "retention.db")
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
