"""Unit-test storage for the Master API.

The Master keeps its state only in PostgreSQL, and create_api() opens that
database for every store a caller does not hand it. The unit tests here call
create_api() with a few stores of their own (or none) and exercise endpoints;
they are about what an endpoint does, not where its rows live, so the stores
they leave out are in-memory SQLite stand-ins with the same SQL. Each is its
own empty database, which is what the in-memory defaults used to give.

This is test-only scaffolding and goes when the unit tests move onto
PostgreSQL (stage 2 of removing SQLite). tests/integration runs the same API
against a real PostgreSQL database.
"""

import pytest


class InMemorySQLiteStorage:
    """MasterStorageConfiguration's store factories over in-memory SQLite."""

    def registry(self):
        from artio_orchestra_master.registry import EnvironmentRegistry

        return EnvironmentRegistry(":memory:")

    def schedules(self, registry):
        from artio_orchestra_master.schedule_store import SQLiteScheduleStore

        return SQLiteScheduleStore(registry, ":memory:")

    def projects(self):
        from artio_orchestra_master.project_registry import SQLiteProjectRegistry

        return SQLiteProjectRegistry(":memory:")

    def datasets(self):
        from artio_orchestra_master.dataset_registry import SQLiteDatasetRegistry

        return SQLiteDatasetRegistry(":memory:")

    def evidence(self):
        from artio_orchestra_master.evidence_store import SQLiteEvidenceStore

        return SQLiteEvidenceStore(":memory:")

    def states(self):
        from artio_orchestra_master.state_store import SQLiteSchedulerStateStore

        return SQLiteSchedulerStateStore(":memory:")

    def dispatch_outbox(self):
        from artio_orchestra_master.dispatch_outbox import SQLiteDispatchOutbox

        return SQLiteDispatchOutbox(":memory:")

    def run_requests(self):
        from artio_orchestra_master.run_requests import SQLiteRunRequestStore

        return SQLiteRunRequestStore(":memory:")

    def audits(self):
        from artio_orchestra_master.audit import SQLiteAuditStore

        return SQLiteAuditStore(":memory:")

    def calendars(self):
        from artio_orchestra_master.calendar_store import SQLiteCalendarStore

        return SQLiteCalendarStore(":memory:")

    def notifications(self):
        from artio_orchestra_master.notifications import SQLiteNotificationOutbox

        return SQLiteNotificationOutbox(":memory:")

    def heartbeats(self):
        from artio_orchestra_master.heartbeats import SQLiteHeartbeatStore

        return SQLiteHeartbeatStore(":memory:")

    def retention_metrics(self):
        from artio_orchestra_master.retention import SQLiteRetentionMetrics

        return SQLiteRetentionMetrics(":memory:")

    def run_trends(self):
        from artio_orchestra_master.run_trends import SQLiteRunTrendStore

        return SQLiteRunTrendStore(":memory:")

    def reports(self):
        from artio_orchestra_master.reporting import SQLiteReportStore

        return SQLiteReportStore(":memory:")

    def workload_meter(self):
        from artio_orchestra_master.metering import SQLiteWorkloadMeter

        return SQLiteWorkloadMeter(":memory:")


class _InMemoryStorageConfiguration:
    @staticmethod
    def from_environment(environment):
        return InMemorySQLiteStorage()


@pytest.fixture(autouse=True)
def _in_memory_master_api_storage(monkeypatch):
    import artio_orchestra_master.api as api

    monkeypatch.setattr(api, "MasterStorageConfiguration", _InMemoryStorageConfiguration)
