import sqlite3
from pathlib import Path
from typing import Any, Callable, Dict, Mapping, Sequence, Tuple

import psycopg

from artio_orchestra_master.postgres_migrations import migrate_postgres


class PostgresTransferError(RuntimeError):
    pass


TableCatalog = Tuple[Tuple[str, Tuple[str, ...]], ...]


MASTER_TABLE_CATALOG: TableCatalog = (
    ("target_environments", (
        "environment_id", "name", "kind", "project_id", "region",
        "runtime_identity_ref", "endpoints_json", "version",
    )),
    ("environment_agents", ("environment_id", "agent_id", "position")),
    ("delegation_grants", ("environment_id", "project_id", "identity_ref")),
    ("job_definitions", (
        "project_id", "job_id", "name", "job_type", "target_environment_ref",
        "launch_spec_json", "priority", "timeout_seconds", "retries",
        "recovery_policy", "extra_attributes", "enabled", "version",
    )),
    ("job_dependencies", (
        "project_id", "job_id", "depends_on_job_id", "position",
    )),
    ("schedules", ("project_id", "job_id", "configuration_json", "version")),
    ("scheduler_dispatches", (
        "project_id", "job_id", "slot", "status", "message_id", "claimed_at",
        "dispatched_at",
    )),
    ("scheduler_skipped_slots", ("project_id", "job_id", "slot", "skipped_at")),
    ("scheduler_cursors", ("project_id", "job_id", "last_evaluated")),
    ("scheduler_events", (
        "project_id", "event_key", "occurrence_id", "created_at", "consumed_at",
    )),
    ("scheduler_outcome_messages", (
        "message_id", "project_id", "job_id", "observed_at",
    )),
    ("scheduler_job_outcomes", (
        "project_id", "job_id", "status", "observed_at", "exit_code", "outputs_json",
    )),
    ("scheduler_signals", ("project_id", "signal", "produced_at")),
    ("scheduler_resources", ("project_id", "resource", "capacity")),
    ("scheduler_resource_reservations", (
        "reservation_id", "resource", "project_id", "job_id", "amount",
        "message_id", "claimed_at", "released_at",
    )),
    ("scheduler_runs", (
        "project_id", "run_id", "job_id", "correlation_id", "status",
        "started_at", "ended_at", "duration_ms", "exit_code", "error",
        "metrics_json", "outputs_json", "artifact_refs_json",
        "produced_datasets_json", "downstream_signals_json", "updated_at",
    )),
    ("scheduler_run_attempts", (
        "project_id", "schedule_instance_id", "attempt_id", "attempt_number",
        "parent_attempt_id", "status", "started_at", "ended_at", "duration_ms",
        "exit_code", "error", "updated_at",
    )),
    ("dispatch_outbox", (
        "dispatch_id", "project_id", "topic", "message_key", "message_value",
        "created_at", "status", "attempt_count", "available_at", "claimed_at",
        "sent_at", "last_error",
    )),
    ("run_requests", (
        "request_id", "project_id", "job_id", "requested_by", "requested_at",
        "status", "message_id", "correlation_id", "dispatched_at", "parameters",
    )),
    ("operator_audit_records", (
        "audit_id", "request_id", "occurred_at", "operator_id", "project_id",
        "method", "path", "status_code",
    )),
    ("business_calendars", (
        "calendar_id", "project_id", "time_zone", "working_weekdays_json",
        "holidays_json", "additional_business_days_json", "version",
    )),
    ("post_run_action_executions", (
        "project_id", "correlation_id", "action_index", "status",
    )),
    ("post_run_action_reruns", (
        "project_id", "correlation_id", "action_index", "rerun_message_id",
        "rerun_correlation_id",
    )),
    ("notification_outbox", (
        "notification_id", "project_id", "channel", "subject", "message",
        "created_at", "status", "attempt_count", "available_at", "claimed_at",
        "last_error",
    )),
    ("child_heartbeats", (
        "project_id", "child_airflow_ref", "agent_id", "reported_at",
        "airflow_version", "executor", "triggerer_enabled", "generic_dag_version",
    )),
    ("retention_metrics", ("metric", "value", "updated_at")),
    ("scheduler_leader_lease", (
        "lease_name", "owner_id", "acquired_at", "expires_at",
    )),
    ("consumer_retries", (
        "consumer_group", "topic", "partition_id", "offset_id", "status",
        "attempt_count", "available_at", "last_error_type", "last_error",
        "updated_at",
    )),
)


def _source_columns(connection: sqlite3.Connection, table: str) -> Tuple[str, ...]:
    return tuple(row[1] for row in connection.execute('PRAGMA table_info("{}")'.format(table)))


def _destination_columns(connection: Any, table: str) -> Tuple[str, ...]:
    rows = connection.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = current_schema() AND table_name = %s
        ORDER BY ordinal_position
        """,
        (table,),
    ).fetchall()
    return tuple(row[0] for row in rows)


def _validate_columns(
    actual: Sequence[str], expected: Sequence[str], database: str, table: str,
    order_sensitive: bool = True,
) -> None:
    matches = (
        tuple(actual) == tuple(expected)
        if order_sensitive
        else sorted(actual) == sorted(expected)
    )
    if not matches:
        raise PostgresTransferError(
            "{} table {} columns mismatch: expected {}; found {}".format(
                database, table, ", ".join(expected), ", ".join(actual) or "none"
            )
        )


def _count(connection: Any, table: str) -> int:
    return int(connection.execute('SELECT COUNT(*) FROM "{}"'.format(table)).fetchone()[0])


def transfer_sqlite_to_postgres(
    source_database: Path,
    destination_dsn: str,
    allow_non_empty: bool = False,
    connection_factory: Callable[..., Any] = psycopg.connect,
    migrate: Callable[[str], Any] = migrate_postgres,
) -> Mapping[str, object]:
    """Copy all Master-owned rows from a read-only SQLite snapshot to PostgreSQL."""
    source_path = Path(source_database).expanduser().resolve()
    if not source_path.is_file():
        raise ValueError("SQLite source database does not exist: {}".format(source_path))
    if not destination_dsn.strip():
        raise ValueError("PostgreSQL DSN is required")

    source_uri = source_path.as_uri() + "?mode=ro"
    with sqlite3.connect(source_uri, uri=True) as source:
        source.execute("BEGIN")
        source_counts: Dict[str, int] = {}
        for table, columns in MASTER_TABLE_CATALOG:
            _validate_columns(_source_columns(source, table), columns, "SQLite source", table)
            source_counts[table] = _count(source, table)

        migrate(destination_dsn)
        with connection_factory(destination_dsn) as destination:
            destination_counts: Dict[str, int] = {}
            for table, columns in MASTER_TABLE_CATALOG:
                _validate_columns(
                    _destination_columns(destination, table),
                    columns,
                    "PostgreSQL destination",
                    table,
                    order_sensitive=False,
                )
                destination_counts[table] = _count(destination, table)

            populated = [
                table for table, count in destination_counts.items() if count > 0
            ]
            if populated and not allow_non_empty:
                raise PostgresTransferError(
                    "PostgreSQL destination is not empty: {}; rerun with explicit "
                    "allow_non_empty only to append without overwriting".format(
                        ", ".join(populated)
                    )
                )

            for table, columns in MASTER_TABLE_CATALOG:
                placeholders = ", ".join(["%s"] * len(columns))
                statement = 'INSERT INTO "{}" ({}) VALUES ({})'.format(
                    table,
                    ", ".join('"{}"'.format(column) for column in columns),
                    placeholders,
                )
                cursor = source.execute(
                    'SELECT {} FROM "{}"'.format(
                        ", ".join('"{}"'.format(column) for column in columns),
                        table,
                    )
                )
                while True:
                    rows = cursor.fetchmany(1000)
                    if not rows:
                        break
                    with destination.cursor() as destination_cursor:
                        destination_cursor.executemany(statement, rows)

            for table, source_count in source_counts.items():
                expected = destination_counts[table] + source_count
                actual = _count(destination, table)
                if actual != expected:
                    raise PostgresTransferError(
                        "row count verification failed for {}: expected {}; found {}".format(
                            table, expected, actual
                        )
                    )

    return {
        "source": str(source_path),
        "tables": dict(source_counts),
        "rows_transferred": sum(source_counts.values()),
    }