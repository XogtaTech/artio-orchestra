import re
import sqlite3
from copy import deepcopy

import pytest

import artio_orchestra_master.postgres_transfer as postgres_transfer
from artio_orchestra_master.postgres_transfer import (
    MASTER_TABLE_CATALOG,
    PostgresTransferError,
    transfer_sqlite_to_postgres,
)


CATALOG = dict(MASTER_TABLE_CATALOG)
INTEGER_COLUMNS = {
    "action_index", "amount", "attempt_count", "capacity", "duration_ms",
    "enabled", "exit_code", "position", "priority", "retries", "status_code",
    "timeout_seconds", "triggerer_enabled", "version",
}


def test_job_definition_transfer_columns_include_recovery_policy() -> None:
    assert CATALOG["job_definitions"][-5:] == (
        "retries", "recovery_policy", "extra_attributes", "enabled", "version",
    )


class FakeCursor:
    def __init__(self, rows):
        self._rows = list(rows)

    def fetchall(self):
        return list(self._rows)

    def fetchone(self):
        return self._rows[0] if self._rows else None


class FakeBatchCursor:
    def __init__(self, connection):
        self.connection = connection

    def __enter__(self):
        return self

    def __exit__(self, exception_type, exception, traceback):
        return False

    def executemany(self, statement, rows):
        table = re.search(r'INSERT INTO "([^"]+)"', statement).group(1)
        if table == self.connection.fail_table:
            raise RuntimeError("injected insert failure")
        self.connection.rows[table].extend(tuple(row) for row in rows)


class FakePostgresConnection:
    def __init__(self, rows=None, columns=None, fail_table=None):
        self.rows = {table: [] for table in CATALOG}
        self.rows.update(deepcopy(rows or {}))
        self.columns = dict(CATALOG if columns is None else columns)
        self.fail_table = fail_table
        self.rolled_back = False

    def __enter__(self):
        self._snapshot = deepcopy(self.rows)
        return self

    def __exit__(self, exception_type, exception, traceback):
        if exception_type is not None:
            self.rows = self._snapshot
            self.rolled_back = True
        return False

    def execute(self, statement, parameters=()):
        if "information_schema.columns" in statement:
            return FakeCursor((column,) for column in self.columns.get(parameters[0], ()))
        if "SELECT COUNT(*)" in statement:
            table = re.search(r'FROM "([^"]+)"', statement).group(1)
            return FakeCursor([(len(self.rows[table]),)])
        raise AssertionError("unexpected statement: {}".format(statement))

    def cursor(self):
        return FakeBatchCursor(self)


def create_source(path):
    with sqlite3.connect(str(path)) as connection:
        for table, columns in MASTER_TABLE_CATALOG:
            definitions = []
            for column in columns:
                if column in {"extra_attributes", "message_value"}:
                    column_type = "BLOB"
                elif column in INTEGER_COLUMNS:
                    column_type = "INTEGER"
                elif column == "value":
                    column_type = "REAL"
                else:
                    column_type = "TEXT"
                definitions.append('"{}" {}'.format(column, column_type))
            connection.execute(
                'CREATE TABLE "{}" ({})'.format(table, ", ".join(definitions))
            )


def insert_row(path, table, values):
    with sqlite3.connect(str(path)) as connection:
        connection.execute(
            'INSERT INTO "{}" VALUES ({})'.format(
                table, ", ".join(["?"] * len(values))
            ),
            values,
        )


def test_transfer_preserves_values_and_verifies_all_table_counts(tmp_path) -> None:
    source = tmp_path / "master.db"
    create_source(source)
    dispatch = (
        "dispatch-1", "finance", "work", "daily", b"\x00\xffpayload",
        "2026-07-30T10:00:00+00:00", "PENDING", 0, None, None, None, "",
    )
    insert_row(source, "dispatch_outbox", dispatch)
    destination = FakePostgresConnection()
    migrated = []

    report = transfer_sqlite_to_postgres(
        source,
        "postgresql://example/artio-orchestra",
        connection_factory=lambda dsn: destination,
        migrate=lambda dsn: migrated.append(dsn),
    )

    assert migrated == ["postgresql://example/artio-orchestra"]
    assert destination.rows["dispatch_outbox"] == [dispatch]
    assert report["rows_transferred"] == 1
    assert report["tables"] == {
        table: (1 if table == "dispatch_outbox" else 0) for table in CATALOG
    }


def test_transfer_opens_sqlite_source_read_only(tmp_path, monkeypatch) -> None:
    source = tmp_path / "master.db"
    create_source(source)
    real_connect = sqlite3.connect
    opened = []

    def read_only_connect(database, *arguments, **keywords):
        connection = real_connect(database, *arguments, **keywords)
        opened.append((database, keywords))
        with pytest.raises(sqlite3.OperationalError, match="readonly"):
            connection.execute("CREATE TABLE forbidden_write (value TEXT)")
        return connection

    monkeypatch.setattr(postgres_transfer.sqlite3, "connect", read_only_connect)

    transfer_sqlite_to_postgres(
        source,
        "postgresql://example/artio-orchestra",
        connection_factory=lambda dsn: FakePostgresConnection(),
        migrate=lambda dsn: None,
    )

    assert opened == [(source.resolve().as_uri() + "?mode=ro", {"uri": True})]


def test_transfer_refuses_non_empty_destination_without_mutation(tmp_path) -> None:
    source = tmp_path / "master.db"
    create_source(source)
    insert_row(source, "retention_metrics", ("rows", 2.5, "now"))
    existing = {"retention_metrics": [("existing", 1.0, "before")]}
    destination = FakePostgresConnection(existing)

    with pytest.raises(PostgresTransferError, match="destination is not empty"):
        transfer_sqlite_to_postgres(
            source,
            "postgresql://example/artio-orchestra",
            connection_factory=lambda dsn: destination,
            migrate=lambda dsn: None,
        )

    assert destination.rows["retention_metrics"] == existing["retention_metrics"]
    assert destination.rolled_back


def test_transfer_rolls_back_every_insert_on_error(tmp_path) -> None:
    source = tmp_path / "master.db"
    create_source(source)
    insert_row(
        source,
        "target_environments",
        ("prod", "Production", "K8S_CLUSTER", "finance", "us-east-1", "runner", "{}", 1),
    )
    insert_row(source, "retention_metrics", ("rows", 2.5, "now"))
    destination = FakePostgresConnection(fail_table="retention_metrics")

    with pytest.raises(RuntimeError, match="injected insert failure"):
        transfer_sqlite_to_postgres(
            source,
            "postgresql://example/artio-orchestra",
            connection_factory=lambda dsn: destination,
            migrate=lambda dsn: None,
        )

    assert all(not rows for rows in destination.rows.values())
    assert destination.rolled_back


def test_transfer_rejects_source_schema_before_migrating_destination(tmp_path) -> None:
    source = tmp_path / "master.db"
    create_source(source)
    with sqlite3.connect(str(source)) as connection:
        connection.execute("ALTER TABLE schedules RENAME TO schedules_old")
        connection.execute(
            "CREATE TABLE schedules (project_id TEXT, job_id TEXT, configuration_json TEXT)"
        )
    migrated = []

    with pytest.raises(PostgresTransferError, match="SQLite source table schedules columns mismatch"):
        transfer_sqlite_to_postgres(
            source,
            "postgresql://example/artio-orchestra",
            connection_factory=lambda dsn: FakePostgresConnection(),
            migrate=lambda dsn: migrated.append(dsn),
        )

    assert migrated == []


def test_transfer_rejects_destination_column_drift(tmp_path) -> None:
    source = tmp_path / "master.db"
    create_source(source)
    columns = dict(CATALOG)
    columns["scheduler_cursors"] = ("project_id", "job_id")

    with pytest.raises(
        PostgresTransferError,
        match="PostgreSQL destination table scheduler_cursors columns mismatch",
    ):
        transfer_sqlite_to_postgres(
            source,
            "postgresql://example/artio-orchestra",
            connection_factory=lambda dsn: FakePostgresConnection(columns=columns),
            migrate=lambda dsn: None,
        )


def test_transfer_accepts_migration_appended_destination_column(tmp_path) -> None:
    source = tmp_path / "master.db"
    create_source(source)
    columns = dict(CATALOG)
    job_columns = list(columns["job_definitions"])
    job_columns.remove("recovery_policy")
    job_columns.append("recovery_policy")
    columns["job_definitions"] = tuple(job_columns)

    report = transfer_sqlite_to_postgres(
        source,
        "postgresql://example/artio-orchestra",
        connection_factory=lambda dsn: FakePostgresConnection(columns=columns),
        migrate=lambda dsn: None,
    )

    assert report["rows_transferred"] == 0