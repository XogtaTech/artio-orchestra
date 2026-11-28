from datetime import datetime, timedelta, timezone

from artio_orchestra_kafka import (
    BusRecord,
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    SQLiteConsumerRetryStore,
)


NOW = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
RECORD = BusRecord("artio-orchestra.xogta.outcomes", "finance", b"value", 7, partition=2)
GROUP = "artio-orchestra-master-outcomes"


def test_retry_state_survives_restart_and_applies_exponential_backoff(tmp_path) -> None:
    database = tmp_path / "retries.db"
    store = SQLiteConsumerRetryStore(database)
    settings = ConsumerRetrySettings(
        max_attempts=3, base_backoff_seconds=2, max_backoff_seconds=3
    )

    first = store.record_failure(RECORD, GROUP, RuntimeError("database down"), NOW, settings)
    store.close()

    delays = []
    restarted = SQLiteConsumerRetryStore(database)
    coordinator = ConsumerRetryCoordinator(
        restarted, settings, clock=lambda: NOW, sleeper=delays.append
    )
    coordinator.prepare(RECORD, GROUP)
    second = coordinator.failed(RECORD, GROUP, RuntimeError("still down"))
    third = coordinator.failed(RECORD, GROUP, RuntimeError("still down"))

    assert first.attempt_count == 1
    assert first.available_at == NOW + timedelta(seconds=2)
    assert delays == [2]
    assert second.attempt_count == 2
    assert second.available_at == NOW + timedelta(seconds=3)
    assert third.status == "EXHAUSTED"
    assert third.attempt_count == 3
    assert third.available_at is None


def test_success_preserves_completed_retry_audit() -> None:
    store = SQLiteConsumerRetryStore()
    coordinator = ConsumerRetryCoordinator(store, clock=lambda: NOW)
    coordinator.failed(RECORD, GROUP, RuntimeError("temporary"))

    coordinator.succeeded(RECORD, GROUP)

    completed = store.get(RECORD, GROUP)
    assert completed.status == "COMPLETED"
    assert completed.attempt_count == 1
    assert completed.available_at is None