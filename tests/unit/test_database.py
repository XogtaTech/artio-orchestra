import sqlite3

import pytest

from artio_orchestra_master.database import (
    SQLiteMigration,
    SQLiteSchemaError,
    configure_sqlite,
    migrate_sqlite,
    require_columns,
)
from artio_orchestra_master.audit import SQLiteAuditStore
from artio_orchestra_master.actions import SQLiteActionExecutionStore
from artio_orchestra_master.calendar_store import SQLiteCalendarStore
from artio_orchestra_master.registry import EnvironmentRegistry
from artio_orchestra_master.notifications import SQLiteNotificationOutbox
from artio_orchestra_master.run_requests import SQLiteRunRequestStore
from artio_orchestra_master.schedule_store import SQLiteScheduleStore
from artio_orchestra_master.scheduler_loop import SQLiteDispatchLedger
from artio_orchestra_master.state_store import SQLiteSchedulerStateStore


def test_component_migrations_are_ordered_atomic_and_idempotent() -> None:
    connection = sqlite3.connect(":memory:")
    migrations = (
        SQLiteMigration(1, lambda database: database.execute("CREATE TABLE jobs (job_id TEXT)")),
        SQLiteMigration(2, lambda database: database.execute("ALTER TABLE jobs ADD COLUMN enabled INTEGER")),
    )

    assert migrate_sqlite(connection, "registry", migrations) == 2
    assert migrate_sqlite(connection, "registry", migrations) == 2
    columns = connection.execute("PRAGMA table_info(jobs)").fetchall()
    assert [row[1] for row in columns] == ["job_id", "enabled"]
    assert connection.execute(
        "SELECT version FROM artio_orchestra_schema_versions WHERE component = 'registry'"
    ).fetchone()[0] == 2


def test_schema_validation_rolls_back_version_record() -> None:
    connection = sqlite3.connect(":memory:")
    connection.execute("CREATE TABLE jobs (job_id TEXT)")

    with pytest.raises(SQLiteSchemaError, match="enabled"):
        migrate_sqlite(
            connection,
            "registry",
            (SQLiteMigration(1, require_columns({"jobs": ("job_id", "enabled")})),),
        )

    assert connection.execute("SELECT * FROM artio_orchestra_schema_versions").fetchall() == []


def test_newer_database_and_invalid_migration_sequences_are_rejected() -> None:
    connection = sqlite3.connect(":memory:")
    migrate_sqlite(connection, "registry", (SQLiteMigration(1, lambda _: None),))
    connection.execute("UPDATE artio_orchestra_schema_versions SET version = 2")
    connection.commit()

    with pytest.raises(SQLiteSchemaError, match="newer"):
        migrate_sqlite(connection, "registry", (SQLiteMigration(1, lambda _: None),))
    with pytest.raises(ValueError, match="contiguous"):
        migrate_sqlite(connection, "scheduler", (SQLiteMigration(2, lambda _: None),))


def test_all_master_stores_register_versions_in_shared_database(tmp_path) -> None:
    database = tmp_path / "master.db"
    registry = EnvironmentRegistry(database)
    SQLiteScheduleStore(registry, database)
    SQLiteDispatchLedger(database)
    SQLiteSchedulerStateStore(database)
    SQLiteAuditStore(database)
    SQLiteCalendarStore(database)
    SQLiteActionExecutionStore(database)
    SQLiteRunRequestStore(database)
    SQLiteNotificationOutbox(database)

    connection = sqlite3.connect(str(database))
    versions = dict(connection.execute(
        "SELECT component, version FROM artio_orchestra_schema_versions ORDER BY component"
    ).fetchall())
    assert versions == {
        "audit": 1,
        "calendars": 1,
        "dispatch-ledger": 1,
        "notifications": 2,
        "post-run-actions": 2,
        "registry": 2,
        "run-requests": 2,
        "scheduler-state": 2,
        "schedules": 1,
    }


def test_registry_rejects_incompatible_legacy_table(tmp_path) -> None:
    database = tmp_path / "legacy.db"
    connection = sqlite3.connect(str(database))
    connection.execute("CREATE TABLE target_environments (environment_id TEXT PRIMARY KEY)")
    connection.commit()
    connection.close()

    with pytest.raises(SQLiteSchemaError, match="target_environments schema mismatch"):
        EnvironmentRegistry(database)


def test_file_database_uses_wal_busy_wait_and_foreign_keys(tmp_path) -> None:
    connection = sqlite3.connect(str(tmp_path / "master.db"))

    configure_sqlite(connection, foreign_keys=True)

    assert connection.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal"
    assert connection.execute("PRAGMA busy_timeout").fetchone()[0] == 5000
    assert connection.execute("PRAGMA synchronous").fetchone()[0] == 1
    assert connection.execute("PRAGMA foreign_keys").fetchone()[0] == 1
    connection.close()
