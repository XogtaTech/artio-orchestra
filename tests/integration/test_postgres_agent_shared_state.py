"""Shared agent state in postgres transport mode, against real PostgreSQL.

Retry budgets and synchronous-invocation results must survive pod
rescheduling: a second store instance (fresh replica) observes exactly what
the first replica recorded.
"""

import os
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg
import pytest

from artio_orchestra_kafka.bus import BusRecord
from artio_orchestra_kafka.postgres_retry import PostgresConsumerRetryStore
from artio_orchestra_kafka.retry import ConsumerRetrySettings

DSN = os.environ.get("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARTIO_ORCHESTRA_TEST_POSTGRES_DSN is not configured")

NOW = datetime(2026, 8, 24, 13, 0, tzinfo=timezone.utc)


@pytest.fixture(autouse=True)
def clean_tables():
    connection = psycopg.connect(DSN, autocommit=True)
    with connection.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS agent_consumer_retries")
        cursor.execute("DROP TABLE IF EXISTS agent_managed_results")
        cursor.execute("DROP TABLE IF EXISTS agent_executions")
    connection.close()


def test_retry_history_survives_replica_reschedule() -> None:
    record = BusRecord(
        topic="artio-orchestra.xogta.finance.work.dispatch",
        key="finance",
        value=b"work",
        offset=7,
    )
    settings = ConsumerRetrySettings(max_attempts=3)

    first_pod = PostgresConsumerRetryStore(DSN)
    first_pod.record_failure(record, "artio-orchestra-agent-finance-agent-a", RuntimeError("broker"), NOW, settings)
    first_pod.record_failure(record, "artio-orchestra-agent-finance-agent-a", RuntimeError("broker"), NOW + timedelta(seconds=5), settings)
    first_pod.close()  # pod dies

    # Replacement pod sees the accumulated budget, not a fresh one.
    replacement = PostgresConsumerRetryStore(DSN)
    try:
        state = replacement.get(record, "artio-orchestra-agent-finance-agent-a")
        assert state.attempt_count == 2
        assert state.status == "RETRYING"
        assert state.available_at > NOW

        replacement.record_failure(
            record, "artio-orchestra-agent-finance-agent-a", RuntimeError("broker"),
            NOW + timedelta(seconds=10), settings,
        )
        exhausted = replacement.get(record, "artio-orchestra-agent-finance-agent-a")
        assert exhausted.status == "EXHAUSTED"
        assert exhausted.available_at is None

        replacement.complete(record, "artio-orchestra-agent-finance-agent-a", NOW + timedelta(seconds=15))
        assert replacement.get(record, "artio-orchestra-agent-finance-agent-a").status == "COMPLETED"
    finally:
        replacement.close()


def test_managed_results_survive_replica_reschedule() -> None:
    from artio_orchestra_agent.drivers import DriverResult
    from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore

    handle = '{"function_name":"ledger","request_id":"request-1"}'
    result = DriverResult(exit_code=0, outputs={"payload": '{"ok":true}'}, error=None)

    first_pod = PostgresManagedResultStore(DSN)
    first_pod.put(handle, result)
    first_pod.close()

    replacement = PostgresManagedResultStore(DSN)
    try:
        observed = replacement.peek(handle)
        assert observed is not None and observed.exit_code == 0
        fetched = replacement.pop(handle)
        assert fetched.outputs == {"payload": '{"ok":true}'}
        assert replacement.peek(handle) is None

        stale_id = str(uuid4())
        replacement.put("stale-{}".format(stale_id), result)
        cutoff = datetime.now(timezone.utc) + timedelta(seconds=5)
        with psycopg.connect(DSN, autocommit=True) as connection:
            with connection.cursor() as cursor:
                cursor.execute(
                    "UPDATE agent_managed_results SET created_at = now() - interval '2 hours' WHERE handle = %s",
                    ("stale-{}".format(stale_id),),
                )
        assert replacement.purge_completed(cutoff) >= 1
    finally:
        replacement.close()
