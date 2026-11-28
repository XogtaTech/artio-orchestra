import os
import sqlite3

import psycopg
import pytest

from artio_orchestra_master import PostgresTransferError, migrate_postgres, transfer_sqlite_to_postgres
from artio_orchestra_master.postgres_transfer import MASTER_TABLE_CATALOG


DSN = os.environ.get("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARTIO_ORCHESTRA_TEST_POSTGRES_DSN is not configured")

INTEGER_COLUMNS = {
    "action_index", "amount", "attempt_count", "capacity", "duration_ms",
    "enabled", "exit_code", "offset_id", "partition_id", "position", "priority", "retries", "status_code",
    "timeout_seconds", "triggerer_enabled", "version",
}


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


@pytest.fixture(autouse=True)
def clean_master_tables():
    migrate_postgres(DSN)
    tables = ", ".join('"{}"'.format(table) for table, _ in MASTER_TABLE_CATALOG)
    with psycopg.connect(DSN) as connection:
        connection.execute("TRUNCATE {} CASCADE".format(tables))


def test_transfer_preserves_sqlite_values_in_real_postgres(tmp_path) -> None:
    source = tmp_path / "master.db"
    create_source(source)
    dispatch = (
        "dispatch-1", "finance", "work", "daily", b"\x00\xffpayload",
        "2026-07-30T10:00:00+00:00", "PENDING", 0, None, None, None, "",
    )
    insert_row(source, "dispatch_outbox", dispatch)

    report = transfer_sqlite_to_postgres(source, DSN)

    assert report["rows_transferred"] == 1
    with psycopg.connect(DSN) as connection:
        row = connection.execute(
            """
            SELECT dispatch_id, project_id, topic, message_key, message_value,
                   created_at, status, attempt_count, available_at, claimed_at,
                   sent_at, last_error
            FROM dispatch_outbox
            """
        ).fetchone()
    assert row == dispatch


def test_transfer_refuses_non_empty_and_rolls_back_real_postgres(tmp_path) -> None:
    source = tmp_path / "master.db"
    create_source(source)
    environment = (
        "prod", "Production", "K8S_CLUSTER", "finance", "us-east-1", "runner", "{}", 1,
    )
    dispatch = (
        "duplicate", "finance", "work", "daily", b"payload", "now", "PENDING",
        0, None, None, None, None,
    )
    insert_row(source, "target_environments", environment)
    insert_row(source, "dispatch_outbox", dispatch)
    with psycopg.connect(DSN) as connection:
        connection.execute(
            """
            INSERT INTO dispatch_outbox (
                dispatch_id, project_id, topic, message_key, message_value,
                created_at, status, attempt_count
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            """,
            dispatch[:8],
        )

    with pytest.raises(PostgresTransferError, match="destination is not empty"):
        transfer_sqlite_to_postgres(source, DSN)

    with pytest.raises(psycopg.errors.UniqueViolation):
        transfer_sqlite_to_postgres(source, DSN, allow_non_empty=True)

    with psycopg.connect(DSN) as connection:
        assert connection.execute("SELECT COUNT(*) FROM target_environments").fetchone()[0] == 0
        assert connection.execute("SELECT COUNT(*) FROM dispatch_outbox").fetchone()[0] == 1
