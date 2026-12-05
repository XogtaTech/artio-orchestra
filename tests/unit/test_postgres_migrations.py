import pytest

from artio_orchestra_master import PostgresMigrationError, migrate_postgres
from artio_orchestra_master.postgres_migrations import migrate_postgres_component
from artio_orchestra_master.postgres_migrations import COMPONENT_ORDER, COMPONENT_SCHEMAS, COMPONENT_VERSIONS


class FakeCursor:
    def __init__(self, row):
        self._row = row

    def fetchone(self):
        return self._row


class FakeConnection:
    def __init__(self, versions=None):
        self.statements = []
        self.versions = dict(versions or {})

    def __enter__(self):
        return self

    def __exit__(self, exception_type, exception, traceback):
        return False

    def execute(self, statement, parameters=()):
        self.statements.append((statement, parameters))
        if "SELECT version FROM artio_orchestra_schema_versions" in statement:
            return FakeCursor(
                (self.versions[parameters[0]],)
                if parameters[0] in self.versions
                else None
            )
        if "INSERT INTO artio_orchestra_schema_versions" in statement:
            self.versions[parameters[0]] = parameters[1]
        return FakeCursor(None)


def test_postgres_migrations_are_ordered_and_idempotent() -> None:
    connection = FakeConnection()
    migrated = migrate_postgres(
        "postgresql://example/artio-orchestra",
        connection_factory=lambda dsn: connection,
    )

    assert migrated == COMPONENT_ORDER
    assert tuple(connection.versions) == COMPONENT_ORDER
    assert dict(connection.versions) == COMPONENT_VERSIONS
    assert any("CREATE TABLE IF NOT EXISTS scheduler_runs" in statement for statement, _ in connection.statements)
    assert any("CREATE TABLE IF NOT EXISTS scheduler_leader_lease" in statement for statement, _ in connection.statements)
    assert any("idx_scheduler_events_active" in statement for statement, _ in connection.statements)

    first_statement_count = len(connection.statements)
    migrate_postgres(
        "postgresql://example/artio-orchestra",
        connection_factory=lambda dsn: connection,
    )
    repeated = connection.statements[first_statement_count:]
    assert repeated
    assert all(
        "artio_orchestra_schema_versions" in statement
        for statement, _ in repeated
    )
    assert tuple(connection.versions) == COMPONENT_ORDER


def test_postgres_migrations_reject_newer_schema() -> None:
    connection = FakeConnection({"schedules": 2})

    with pytest.raises(PostgresMigrationError, match="schedules schema version 2"):
        migrate_postgres(
            "postgresql://example/artio-orchestra",
            connection_factory=lambda dsn: connection,
        )


def test_current_component_migration_does_not_reissue_ddl() -> None:
    connection = FakeConnection({"schedules": 1})

    migrate_postgres_component(
        "postgresql://example/artio-orchestra",
        "schedules",
        connection_factory=lambda dsn: connection,
    )

    assert connection.statements
    assert all(
        "artio_orchestra_schema_versions" in statement
        for statement, _ in connection.statements
    )


def test_postgres_migration_catalog_covers_process_owned_components() -> None:
    expected = {
        "projects",
        "governance-evidence",
        "dataset-registry",
        "schedules",
        "dispatch-ledger",
        "scheduler-state",
        "dispatch-outbox",
        "run-requests",
        "audit",
        "calendars",
        "post-run-actions",
        "notifications",
        "child_heartbeats",
        "retention-metrics",
        "scheduler-leader",
        "agent-groups",
        "consumer-retries",
        "run-trends",
        "reports",
        "workload-meter",
        "evidence-archive",
    }

    assert expected == set(COMPONENT_SCHEMAS)
