from datetime import datetime, timedelta, timezone

import pytest

from artio_orchestra_master.dispatch_outbox import (
    DispatchPublisher,
    DispatchPublisherRun,
    DispatchRecord,
    PostgresDispatchOutbox,
)


NOW = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)


def dispatch(value: bytes = b"work", dispatch_id: str = "message-1") -> DispatchRecord:
    return DispatchRecord(
        dispatch_id,
        "finance",
        "artio-orchestra.xogta.finance.work.dispatch",
        "finance",
        value,
        NOW,
    )


def test_dispatch_outbox_is_durable_and_idempotent(postgres_dsn) -> None:
    outbox = PostgresDispatchOutbox(postgres_dsn)

    assert outbox.enqueue(dispatch()) == dispatch()
    assert outbox.enqueue(dispatch()) == dispatch()
    with pytest.raises(ValueError, match="already exists"):
        outbox.enqueue(dispatch(b"different"))
    outbox.close()

    assert PostgresDispatchOutbox(postgres_dsn).get("message-1") == dispatch()


def test_expired_dispatch_claim_is_recovered_by_another_connection(postgres_dsn) -> None:
    first = PostgresDispatchOutbox(postgres_dsn)
    second = PostgresDispatchOutbox(postgres_dsn)
    first.enqueue(dispatch())

    claimed = first.claim_next(NOW)

    assert claimed.status == "CLAIMED"
    assert claimed.attempt_count == 1
    assert second.claim_next(NOW) is None
    reclaimed = second.claim_next(NOW + timedelta(seconds=61))
    assert reclaimed.dispatch_id == "message-1"
    assert reclaimed.attempt_count == 2
    with pytest.raises(ValueError, match="claim is not active"):
        first.mark_sent(claimed.dispatch_id, claimed.claimed_at, NOW)


def test_publisher_retries_failure_then_marks_broker_delivery_sent(postgres_dsn) -> None:
    class Bus:
        attempts = 0

        def publish(self, topic, key, value):
            self.attempts += 1
            if self.attempts == 1:
                raise RuntimeError("Kafka unavailable")

    outbox = PostgresDispatchOutbox(postgres_dsn)
    outbox.enqueue(dispatch())
    publisher = DispatchPublisher(outbox, Bus(), retry_after_seconds=15)

    assert publisher.run_once(NOW) == DispatchPublisherRun(1, 0, 1)
    failed = outbox.get("message-1")
    assert failed.status == "PENDING"
    assert failed.available_at == NOW + timedelta(seconds=15)
    assert failed.last_error == "Kafka unavailable"
    assert publisher.run_once(NOW + timedelta(seconds=14)) == DispatchPublisherRun(0, 0, 0)
    assert publisher.run_once(NOW + timedelta(seconds=15)) == DispatchPublisherRun(1, 1, 0)
    sent = outbox.get("message-1")
    assert sent.status == "SENT"
    assert sent.sent_at == NOW + timedelta(seconds=15)


def test_purge_sent_removes_old_rows_in_bounded_batches(postgres_dsn) -> None:
    outbox = PostgresDispatchOutbox(postgres_dsn)
    old = dispatch(dispatch_id="old")
    recent = dispatch(dispatch_id="recent")
    outbox.enqueue(old)
    outbox.enqueue(recent)
    old_claim = outbox.claim_next(NOW)
    outbox.mark_sent(old_claim.dispatch_id, old_claim.claimed_at, NOW)
    recent_claim = outbox.claim_next(NOW + timedelta(seconds=1))
    outbox.mark_sent(recent_claim.dispatch_id, recent_claim.claimed_at, NOW + timedelta(days=1))

    assert outbox.purge_sent(NOW + timedelta(days=1), limit=1) == 1
    with pytest.raises(KeyError):
        outbox.get("old")
    assert outbox.get("recent").status == "SENT"


def test_purge_sent_preserves_pending_and_claimed_rows(postgres_dsn) -> None:
    outbox = PostgresDispatchOutbox(postgres_dsn)
    outbox.enqueue(dispatch())
    outbox.claim_next(NOW)

    assert outbox.purge_sent(NOW + timedelta(days=1)) == 0
    assert outbox.get("message-1").status == "CLAIMED"