from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_core import RuntimeType
from artio_orchestra_core import attempt_id as derive_attempt_id
from artio_orchestra_kafka.postgres_schema import AGENT_EXECUTIONS_SCHEMA


NOW = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)


def test_execution_identity_and_remote_handle_survive_reopen(postgres_dsn) -> None:
    first = PostgresExecutionStore(postgres_dsn)
    started = first.start("message-1", "run-1", RuntimeType.DATABRICKS, NOW)
    first.attach_remote_handle("message-1", RuntimeType.DATABRICKS, "remote-42")
    first.close()

    second = PostgresExecutionStore(postgres_dsn)
    restored = second.start("message-1", "different-run", RuntimeType.DATABRICKS, NOW)

    assert restored.run_id == started.run_id
    assert restored.remote_handle == "remote-42"
    assert restored.status == "ACTIVE"
    assert restored.schedule_instance_id == "run-1"
    assert restored.attempt_id == derive_attempt_id("run-1", 0)


def test_retry_attempt_is_linked_to_stable_schedule_instance(postgres_dsn) -> None:
    root = "11111111-1111-5111-8111-111111111111"
    first_attempt = derive_attempt_id(root, 0)
    store = PostgresExecutionStore(postgres_dsn)
    first = store.start(
        "message-1", root, RuntimeType.PYTHON, NOW,
        schedule_instance_id=root, attempt_id=first_attempt,
    )
    store.close()

    reopened = PostgresExecutionStore(postgres_dsn)
    duplicate = reopened.start(
        "message-1", "different-run", RuntimeType.PYTHON, NOW,
        schedule_instance_id="different-run",
    )
    retry = reopened.start(
        "message-2", root, RuntimeType.PYTHON, NOW,
        schedule_instance_id=root,
        attempt_number=1,
        parent_attempt_id=first.attempt_id,
    )

    assert duplicate == first
    assert retry.run_id == root
    assert retry.schedule_instance_id == root
    assert retry.attempt_id == derive_attempt_id(root, 1)
    assert retry.parent_attempt_id == first.attempt_id


def test_completed_execution_is_idempotent_and_durable(postgres_dsn) -> None:
    store = PostgresExecutionStore(postgres_dsn)
    store.start("message-1", "run-1", RuntimeType.PYTHON, NOW)

    completed = store.complete("message-1", NOW)
    assert store.complete("message-1", NOW) == completed
    store.close()

    assert PostgresExecutionStore(postgres_dsn).get("message-1") == completed


def test_message_cannot_change_runtime_or_remote_handle(postgres_dsn) -> None:
    store = PostgresExecutionStore(postgres_dsn)
    store.start("message-1", "run-1", RuntimeType.DATABRICKS, NOW)
    store.attach_remote_handle("message-1", RuntimeType.DATABRICKS, "remote-42")

    with pytest.raises(ValueError, match="another runtime"):
        store.start("message-1", "run-2", RuntimeType.EMR, NOW)
    with pytest.raises(ValueError, match="different remote handle"):
        store.attach_remote_handle("message-1", RuntimeType.DATABRICKS, "remote-43")


def test_purge_completed_removes_old_rows_in_bounded_batches(postgres_dsn) -> None:
    store = PostgresExecutionStore(postgres_dsn)
    old = datetime(2026, 7, 1, tzinfo=timezone.utc)
    recent = datetime(2026, 7, 30, tzinfo=timezone.utc)
    store.start("old", "run-old", RuntimeType.PYTHON, old)
    store.complete("old", old + timedelta(minutes=1))
    store.start("recent", "run-recent", RuntimeType.PYTHON, recent)
    store.complete("recent", recent + timedelta(minutes=1))
    store.start("active", "run-active", RuntimeType.PYTHON, old)

    assert store.purge_completed(recent, limit=1) == 1
    assert store.find("old") is None
    assert store.find("recent") is not None
    assert store.find("active") is not None


def test_a_journal_from_before_the_purge_index_gains_it_once_whoever_starts_first(postgres_dsn) -> None:
    index = "SELECT indexdef FROM pg_indexes WHERE schemaname = current_schema() AND indexname = " \
        "'idx_agent_executions_completed_at'"
    with psycopg.connect(postgres_dsn, autocommit=True) as connection:
        connection.execute(AGENT_EXECUTIONS_SCHEMA)
        # Enough rows that the replicas' index builds overlap.
        connection.execute(
            "INSERT INTO agent_executions (message_id, run_id, runtime_type, started_at, status, completed_at) "
            "SELECT g::text, 'r', 'PYTHON', now(), 'COMPLETED', now() FROM generate_series(1, 50000) g")
        with ThreadPoolExecutor(8) as pool:
            list(pool.map(PostgresExecutionStore, [postgres_dsn] * 8))
        definition = connection.execute(index).fetchone()[0]
    assert "(completed_at) WHERE (status = 'COMPLETED'::text)" in definition


def test_purge_completed_requires_aware_cutoff_and_positive_limit(postgres_dsn) -> None:
    store = PostgresExecutionStore(postgres_dsn)

    with pytest.raises(ValueError, match="timezone-aware"):
        store.purge_completed(datetime(2026, 7, 30))
    with pytest.raises(ValueError, match="positive"):
        store.purge_completed(datetime(2026, 7, 30, tzinfo=timezone.utc), limit=0)


def test_preemption_recovery_metadata_survives_reopen(postgres_dsn) -> None:
    store = PostgresExecutionStore(postgres_dsn)
    store.start("message-1", "run-1", RuntimeType.SPARK, NOW, selected_pool="spot")

    preempted = store.record_preemption(
        "message-1",
        reason="provider-reclaim",
        resume_pool="on-demand",
        checkpoint_ref="s3://checkpoints/run-1/42",
    )

    assert preempted.status == "ACTIVE"
    assert preempted.preemption_count == 1
    assert preempted.resume_pool == "on-demand"
    store.close()
    reopened = PostgresExecutionStore(postgres_dsn)
    restored = reopened.get("message-1")
    assert restored == preempted
    resumed = reopened.mark_resumed("message-1", "on-demand")
    assert resumed.resume_pool is None
    assert resumed.selected_pool == "on-demand"
    assert resumed.checkpoint_ref == "s3://checkpoints/run-1/42"