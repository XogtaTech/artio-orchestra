"""An Agent on a least-privilege role, against real PostgreSQL.

The Master's role owns the bus database and creates every table in it; the
Agent's role holds only deploy/postgres/bus-agent-grants.sql. The Agent must
start (no DDL), claim work, keep its journal and report an outcome, and be
refused everything else.
"""

import os
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import make_conninfo

from artio_orchestra_core import RuntimeType
from artio_orchestra_kafka.postgres_bus import PostgresBus
from artio_orchestra_kafka.postgres_retry import PostgresConsumerRetryStore
from artio_orchestra_kafka.retry import ConsumerRetrySettings

DSN = os.environ.get("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARTIO_ORCHESTRA_TEST_POSTGRES_DSN is not configured")

GRANTS = Path(__file__).resolve().parents[2] / "deploy" / "postgres" / "bus-agent-grants.sql"
NOW = datetime(2026, 12, 19, 9, 0, tzinfo=timezone.utc)


def _grant_statements(agent_role: str):
    """The grants file as psql would run it with -v agent_role=..."""
    text = "\n".join(
        line for line in GRANTS.read_text().splitlines()
        if not line.lstrip().startswith(("--", "\\"))
    )
    quoted = '"{}"'.format(agent_role.replace('"', '""'))
    text = text.replace(':"agent_role"', quoted)
    return [statement.strip() for statement in text.split(";") if statement.strip()]


@pytest.fixture
def bus_database():
    admin = psycopg.connect(DSN, autocommit=True)
    can = admin.execute(
        "SELECT rolsuper OR (rolcreaterole AND rolcreatedb) FROM pg_roles WHERE rolname = current_user"
    ).fetchone()[0]
    if not can:
        admin.close()
        pytest.skip("the test DSN's role cannot create roles and databases")
    suffix = uuid4().hex[:10]
    database, owner, agent = "bus_lp_" + suffix, "bus_lp_owner_" + suffix, "bus_lp_agent_" + suffix
    owner_password, agent_password = uuid4().hex, uuid4().hex
    # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
    admin.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(owner), sql.Literal(owner_password)))
    # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
    admin.execute(sql.SQL("CREATE ROLE {} LOGIN PASSWORD {}").format(sql.Identifier(agent), sql.Literal(agent_password)))
    # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
    admin.execute(sql.SQL("CREATE DATABASE {} OWNER {}").format(sql.Identifier(database), sql.Identifier(owner)))
    # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
    admin.execute(sql.SQL("REVOKE ALL ON DATABASE {} FROM PUBLIC").format(sql.Identifier(database)))
    # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
    admin.execute(sql.SQL("GRANT CONNECT ON DATABASE {} TO {}").format(sql.Identifier(database), sql.Identifier(agent)))
    try:
        yield {
            "admin": make_conninfo(DSN, dbname=database),
            "owner": make_conninfo(DSN, dbname=database, user=owner, password=owner_password),
            "agent": make_conninfo(DSN, dbname=database, user=agent, password=agent_password),
            "agent_role": agent,
        }
    finally:
        # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
        admin.execute(sql.SQL("DROP DATABASE IF EXISTS {} WITH (FORCE)").format(sql.Identifier(database)))
        # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
        admin.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(agent)))
        # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
        admin.execute(sql.SQL("DROP ROLE IF EXISTS {}").format(sql.Identifier(owner)))
        admin.close()


def test_agent_role_takes_work_and_reports_but_cannot_administer(bus_database) -> None:
    from artio_orchestra_agent.drivers import DriverResult
    from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
    from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
    from artio_orchestra_agent.runtime_credentials import PostgresTokenReplayCache

    # The Master starts first and creates the bus and the Agents' journal.
    master = PostgresBus(bus_database["owner"], idle_pause_seconds=0.0, agent_journal=True)
    with psycopg.connect(bus_database["owner"], autocommit=True) as owner:
        owner.execute("CREATE TABLE schedules (schedule_id TEXT PRIMARY KEY)")
        owner.execute("INSERT INTO schedules VALUES ('nightly')")
    with psycopg.connect(bus_database["admin"], autocommit=True) as admin:
        for statement in _grant_statements(bus_database["agent_role"]):
            admin.execute(statement)

    agent_dsn = bus_database["agent"]
    agent = PostgresBus(agent_dsn, idle_pause_seconds=0.0)
    journal = PostgresExecutionStore(agent_dsn)
    results = PostgresManagedResultStore(agent_dsn)
    retries = PostgresConsumerRetryStore(agent_dsn)
    tokens = PostgresTokenReplayCache(agent_dsn)
    try:
        work = "artio-orchestra.xogta.retail.work.dispatch"
        outcomes = "artio-orchestra.xogta.retail.outcomes"
        master.publish(work, "retail", b"run nightly")

        record = agent.poll(work, "agent-a")
        assert record is not None and record.value == b"run nightly"
        journal.start("m-1", "run-1", RuntimeType.PYTHON, NOW)
        results.put("h-1", DriverResult(exit_code=0, outputs={}, error=None))
        assert results.peek("h-1") is not None
        retries.complete(record, "agent-a", NOW)
        assert journal.complete("m-1", NOW).status == "COMPLETED"
        agent.publish(outcomes, "retail", b"succeeded")
        agent.acknowledge(record, "agent-a")
        assert agent.lag(work, "agent-a") == 0
        assert journal.purge_completed(datetime(2100, 1, 1, tzinfo=timezone.utc)) == 1
        results.put("h-2", DriverResult(exit_code=0, outputs={}, error=None))
        assert results.purge_completed(datetime(2100, 1, 1, tzinfo=timezone.utc)) == 2
        retries.record_failure(record, "agent-a", RuntimeError("no"), NOW, ConsumerRetrySettings())
        retries.complete(record, "agent-a", NOW)
        assert retries.purge_completed(datetime(2100, 1, 1, tzinfo=timezone.utc)) == 1
        # The token replay cache: record a delivery, purge an expired one.
        tokens.claim("jti-old", "m-0", NOW, now=NOW - timedelta(hours=1))
        tokens.claim("jti-1", "m-1", NOW + timedelta(hours=1), now=NOW)
        assert tokens.contains("jti-1") and not tokens.contains("jti-old")

        outcome = master.poll(outcomes, "master")
        assert outcome is not None and outcome.value == b"succeeded"
        master.acknowledge(outcome, "master")
        # Consumed messages are the Master's to purge, not the Agent's.
        with pytest.raises(psycopg.errors.InsufficientPrivilege):
            agent.purge_consumed_before(datetime(2100, 1, 1, tzinfo=timezone.utc))
        assert master.purge_consumed_before(datetime(2100, 1, 1, tzinfo=timezone.utc)) == 2

        refused = [
            "CREATE TABLE intruder (a int)",
            "CREATE TEMP TABLE intruder (a int)",
            "ALTER TABLE artio_orchestra_bus_messages ADD COLUMN x int",
            "DROP TABLE agent_executions",
            "TRUNCATE artio_orchestra_bus_messages",
            "CREATE ROLE intruder",
            "ALTER ROLE CURRENT_USER CREATEROLE",
            "GRANT SELECT ON schedules TO PUBLIC",
            "SELECT * FROM schedules",
            "INSERT INTO schedules VALUES ('mine')",
            "DELETE FROM artio_orchestra_bus_messages",
            "UPDATE artio_orchestra_bus_messages SET payload = 'x'",
            "UPDATE artio_orchestra_bus_messages SET topic = 'x'",
        ]
        with psycopg.connect(agent_dsn, autocommit=True) as connection:
            for statement in refused:
                with pytest.raises(psycopg.errors.InsufficientPrivilege):
                    connection.execute(statement)
    finally:
        for store in (agent, journal, results, retries, tokens, master):
            store.close()


def test_an_agent_upgraded_before_the_master_starts_without_the_purge_index(bus_database, caplog) -> None:
    from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore

    PostgresBus(bus_database["owner"], idle_pause_seconds=0.0, agent_journal=True).close()
    with psycopg.connect(bus_database["admin"], autocommit=True) as admin:
        for statement in _grant_statements(bus_database["agent_role"]):
            admin.execute(statement)
        admin.execute("DROP INDEX idx_agent_executions_completed_at")  # as v1.6.6 left it
        journal = PostgresExecutionStore(bus_database["agent"])
        try:
            assert "idx_agent_executions_completed_at is missing" in caplog.text
            journal.start("m-1", "run-1", RuntimeType.PYTHON, NOW)
            journal.complete("m-1", NOW)
            assert journal.purge_completed(datetime(2100, 1, 1, tzinfo=timezone.utc)) == 1
            PostgresBus(bus_database["owner"], idle_pause_seconds=0.0, agent_journal=True).close()
            assert admin.execute(
                "SELECT to_regclass('idx_agent_executions_completed_at')").fetchone()[0] is not None
        finally:
            journal.close()


def test_an_agent_upgraded_before_the_master_keeps_outcomes_once_the_master_has_started(bus_database, caplog) -> None:
    from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore


    PostgresBus(bus_database["owner"], idle_pause_seconds=0.0, agent_journal=True).close()
    with psycopg.connect(bus_database["admin"], autocommit=True) as admin:
        for statement in _grant_statements(bus_database["agent_role"]):
            admin.execute(statement)
        admin.execute("ALTER TABLE agent_executions DROP COLUMN final_outcome")  # as v1.6.7 left it
        journal = PostgresExecutionStore(bus_database["agent"])
        try:
            assert "column final_outcome, local_job or cancellation of agent_executions is missing" in caplog.text
            journal.start("m-1", "run-1", RuntimeType.PYTHON, NOW)
            assert journal.finish("m-1", b"outcome") == b"outcome"
            assert journal.get("m-1").final_outcome is None
            journal.start("m-2", "run-2", RuntimeType.PYTHON, NOW, held=True)
            assert journal.get("m-2").may_have_started  # it cannot be told that it was not
            assert journal.request_cancellation("m-2", b"command") is False
            assert journal.complete("m-2", NOW).status == "COMPLETED"
            assert journal.ended_elsewhere(["m-1", "m-2"], "") == [("m-2", False, None)]
            assert journal.set_local_job("m-1", "", None) and not journal.set_local_job("m-1", "another", None)
            PostgresBus(bus_database["owner"], idle_pause_seconds=0.0, agent_journal=True).close()
            journal.finish("m-1", b"outcome")
            assert journal.get("m-1").final_outcome == b"outcome"
            assert journal.complete("m-1", NOW).final_outcome is None
        finally:
            journal.close()


def test_an_agent_that_may_not_use_the_watch_tables_goes_on_from_memory(bus_database, caplog) -> None:
    from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
    from artio_orchestra_agent.watch_arrivals import Arrival, Watch

    PostgresBus(bus_database["owner"], idle_pause_seconds=0.0, agent_journal=True).close()
    watch, arrivals = Watch("finance", "feed", "m-1", asks=True), [Arrival("/landing/a.csv", 1, 1)]
    with psycopg.connect(bus_database["admin"], autocommit=True) as admin:
        for statement in _grant_statements(bus_database["agent_role"]):
            if "agent_watch" not in statement:  # after the Master's upgrade, before the grants are run again
                admin.execute(statement)
        journal = PostgresExecutionStore(bus_database["agent"])
        try:
            kept = journal.watch_arrivals("agent-a")
            assert not kept.kept and "run bus-agent-grants.sql again" in caplog.text
            assert kept.take(watch, arrivals) == arrivals and kept.undecided(watch, arrivals) == []
            assert kept.that_released(watch, "m-0") == [] and kept.purge_completed(NOW) == 0
            for statement in _grant_statements(bus_database["agent_role"]):
                admin.execute(statement)
            kept = journal.watch_arrivals("agent-a")
            assert kept.kept and kept.take(watch, arrivals) == arrivals
        finally:
            journal.close()


def test_the_grants_are_all_or_nothing(bus_database) -> None:
    """Run too early, before a table of this version is there."""
    PostgresBus(bus_database["owner"], idle_pause_seconds=0.0, agent_journal=True).close()
    held = "SELECT has_table_privilege(%s, %s, 'INSERT')"
    with psycopg.connect(bus_database["admin"], autocommit=True) as admin:
        for statement in _grant_statements(bus_database["agent_role"]):
            admin.execute(statement)
        admin.execute("DROP TABLE agent_watched_jobs")
        with pytest.raises(psycopg.errors.UndefinedTable):
            for statement in _grant_statements(bus_database["agent_role"]):
                admin.execute(statement)
        admin.execute("ROLLBACK")  # as psql does when it ends
        for table in ("agent_workload_tokens", "agent_executions"):
            assert admin.execute(held, (bus_database["agent_role"], table)).fetchone() == (True,)


def test_grants_file_names_every_agent_table() -> None:
    text = GRANTS.read_text()
    for table in (
        "artio_orchestra_bus_messages",
        "artio_orchestra_bus_offsets",
        "artio_orchestra_bus_leases",
        "agent_executions",
        "agent_managed_results",
        "agent_consumer_retries",
        "agent_workload_tokens",
        "agent_watch_agents",
        "agent_watched_jobs",
        "agent_watch_arrivals",
    ):
        assert re.search(r"\b{}\b".format(table), text), table
