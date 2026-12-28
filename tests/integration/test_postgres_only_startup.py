"""Orchestra's processes start only against PostgreSQL.

Without a DSN the Agent and the Master refuse to start, naming the variable
to set, rather than falling back to a local SQLite file. With one, the Agent
builds its journal, retry history and result stores in that database.
"""

import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import pytest

from artio_orchestra_agent.app import AgentApplication, AgentSettings, _result_store_for
from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
from tests.secret_files import secret_file


DSN = os.environ.get("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARTIO_ORCHESTRA_TEST_POSTGRES_DSN is not configured")

REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
STORAGE_VARIABLES = (
    "ARTIO_ORCHESTRA_POSTGRES_DSN",
    "ARTIO_ORCHESTRA_JOURNAL_DATABASE",
    "ARTIO_ORCHESTRA_BUS_DATABASE",
)
# And their file forms, which is how a deployment now supplies the DSNs.
STORAGE_VARIABLES += tuple(name + "_FILE" for name in STORAGE_VARIABLES)
KAFKA = {
    "ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS": "kafka.artio-orchestra.internal:9094",
    "ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME": "finance-agent-a",
    "ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE": secret_file("mounted-secret"),
    "ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION": "/var/run/artio-orchestra/kafka/ca.crt",
    "ARTIO_ORCHESTRA_KAFKA_SSL_CERTIFICATE_LOCATION": "/var/run/artio-orchestra/kafka/tls.crt",
    "ARTIO_ORCHESTRA_KAFKA_SSL_KEY_LOCATION": "/var/run/artio-orchestra/kafka/tls.key",
}
AGENT = {
    "ARTIO_ORCHESTRA_AGENT_ID": "finance-agent-a",
    "ARTIO_ORCHESTRA_TENANT_ID": "xogta",
    "ARTIO_ORCHESTRA_PROJECT_ID": "finance",
    "ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF": "finance-child",
    "ARTIO_ORCHESTRA_REPOSITORY_ROOT": str(REPOSITORY_ROOT),
    **KAFKA,
}


def start(module: str, *arguments: str, **values: str) -> subprocess.CompletedProcess:
    environment = {
        key: value for key, value in os.environ.items() if key not in STORAGE_VARIABLES
    }
    environment.update(values)
    return subprocess.run(
        [sys.executable, "-m", module, *arguments],
        env=environment,
        cwd=REPOSITORY_ROOT,
        capture_output=True,
        text=True,
        timeout=60,
    )


def test_agent_refuses_to_start_without_a_journal_database() -> None:
    result = start("artio_orchestra_agent", **AGENT)

    assert result.returncode != 0
    assert "ARTIO_ORCHESTRA_JOURNAL_DATABASE is required" in result.stderr


def test_master_scheduler_refuses_to_start_without_a_postgres_dsn() -> None:
    result = start(
        "artio_orchestra_master",
        "scheduler",
        ARTIO_ORCHESTRA_TENANT_ID="xogta",
        ARTIO_ORCHESTRA_REPOSITORY_ROOT=str(REPOSITORY_ROOT),
        **KAFKA,
    )

    assert result.returncode != 0
    assert "ARTIO_ORCHESTRA_POSTGRES_DSN is required" in result.stderr


def test_master_api_refuses_to_start_without_a_postgres_dsn() -> None:
    result = start(
        "uvicorn",
        "artio_orchestra_master.api:app",
        "--port",
        "0",
        ARTIO_ORCHESTRA_JSON_LOGGING="false",
    )

    assert result.returncode != 0
    assert "ARTIO_ORCHESTRA_POSTGRES_DSN is required" in result.stderr


def test_agent_with_a_journal_database_keeps_its_state_in_postgres(tmp_path, monkeypatch) -> None:
    monkeypatch.setattr("artio_orchestra_agent.managed_wiring.build_managed_clients", lambda *_, **__: {})
    with psycopg.connect(DSN, autocommit=True) as connection:
        for table in ("agent_consumer_retries", "agent_managed_results", "agent_executions"):
            # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
            connection.execute("DROP TABLE IF EXISTS {}".format(table))

    class Bus:
        def close(self):
            pass

    settings = AgentSettings.from_environment({
        **AGENT,
        "ARTIO_ORCHESTRA_JOURNAL_DATABASE_FILE": secret_file(DSN),
        "ARTIO_ORCHESTRA_MANAGED_RUNTIMES": "lambda",
    })
    application = AgentApplication(settings, bus=Bus(), ready_file=tmp_path / "ready")
    try:
        assert isinstance(application._purged_stores["agent_executions"], PostgresExecutionStore)
        # What the retention purge covers.
        assert set(application._purged_stores) == {
            "agent_executions", "agent_consumer_retries", "agent_managed_results", "agent_watch_arrivals"}
        assert application._purge_journal(datetime.now(timezone.utc)) is False
    finally:
        application.close()
    # Managed runtimes need a provider SDK to start; their result store is
    # built the same way and checked on its own.
    results = _result_store_for(settings)
    assert isinstance(results, PostgresManagedResultStore)
    results.close()

    with psycopg.connect(DSN) as connection:
        tables = {
            row[0]
            for row in connection.execute(
                "SELECT tablename FROM pg_tables WHERE schemaname = current_schema()"
            )
        }
    assert {"agent_executions", "agent_consumer_retries", "agent_managed_results"} <= tables
