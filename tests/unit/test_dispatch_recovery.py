"""Artio Orchestra dispatch, driven through the states a restart can find it in.

The outbox is the durable fact: PENDING, CLAIMED, SENT, with claimed_at as a
fencing token so a worker whose lease expired cannot finish work another worker
has taken over. The existing tests cover a publish that fails. What they do not
cover is the case that matters most and looks identical from inside the
process: a publish that *succeeded* at the broker and whose acknowledgement was
lost on the way back.

The engine cannot tell those apart, so it must not try. It retries, and the
contract that makes the retry safe is that the redelivered message is the same
message — same dispatch_id, same key, same bytes — so the consumer can
recognise it. A retry gets another attempt; it does not become another
dispatch.
"""

from datetime import datetime, timedelta, timezone

import pytest

from artio_orchestra_master.dispatch_outbox import (
    DispatchPublisher,
    DispatchPublisherRun,
    DispatchRecord,
    PostgresDispatchOutbox,
)

NOW = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)


def dispatch(dispatch_id: str = "message-1", value: bytes = b"work") -> DispatchRecord:
    return DispatchRecord(
        dispatch_id,
        "finance",
        "artio-orchestra.xogta.finance.work.dispatch",
        "finance",
        value,
        NOW,
    )


class LosingAckBus:
    """Publishes for real, then reports failure — a lost acknowledgement."""

    def __init__(self, lose_first: int = 1) -> None:
        self.delivered: list[tuple[str, str, bytes]] = []
        self._lose_first = lose_first

    def publish(self, topic, key, value):
        self.delivered.append((topic, key, value))
        if len(self.delivered) <= self._lose_first:
            raise RuntimeError("broker acknowledged nothing; the connection dropped")


def test_a_lost_acknowledgement_redelivers_the_same_message(postgres_dsn) -> None:
    outbox = PostgresDispatchOutbox(postgres_dsn)
    outbox.enqueue(dispatch())
    bus = LosingAckBus()
    publisher = DispatchPublisher(outbox, bus, retry_after_seconds=15)

    # The broker has it; the publisher was told otherwise.
    assert publisher.run_once(NOW) == DispatchPublisherRun(1, 0, 1)
    assert len(bus.delivered) == 1

    pending = outbox.get("message-1")
    assert pending.status == "PENDING", "an unacknowledged dispatch must be retried"
    assert pending.attempt_count == 1, "the attempt must be counted"

    # The retry sends the same message rather than a new one, which is what
    # lets the consumer recognise it as a duplicate rather than a second
    # instruction.
    assert publisher.run_once(NOW + timedelta(seconds=15)) == DispatchPublisherRun(1, 1, 0)
    assert len(bus.delivered) == 2
    assert bus.delivered[0] == bus.delivered[1], "the redelivery is not the same message"
    assert outbox.get("message-1").status == "SENT"


def test_the_duplicate_is_identifiable_by_the_consumer(postgres_dsn) -> None:
    """At-least-once is only safe if the duplicate can be recognised.

    The dispatch_id is the identity, and it survives the retry. Without that
    the consumer sees two indistinguishable instructions and has no basis for
    doing the work once.
    """
    outbox = PostgresDispatchOutbox(postgres_dsn)
    outbox.enqueue(dispatch())
    bus = LosingAckBus(lose_first=3)
    publisher = DispatchPublisher(outbox, bus, retry_after_seconds=1)

    at = NOW
    for _ in range(4):
        publisher.run_once(at)
        at += timedelta(seconds=1)

    assert len(bus.delivered) == 4, "four attempts reached the broker"
    assert len({d for d in bus.delivered}) == 1, "every attempt must be the identical message"
    # attempt_count counts claims, not failures: four deliveries, four attempts.
    assert outbox.get("message-1").attempt_count == 4


def test_a_worker_whose_lease_expired_cannot_finish_the_work(postgres_dsn) -> None:
    """The fencing token.

    A worker that stalls past its lease has its record taken by another. When
    it wakes it must not be able to mark the dispatch sent: the record it is
    holding is no longer the record that exists, and marking it would strand
    the second worker's claim and hide a message that was never published.
    """
    outbox = PostgresDispatchOutbox(postgres_dsn)
    outbox.enqueue(dispatch())

    stalled = outbox.claim_next(NOW, lease_seconds=60)
    assert stalled is not None

    # Its lease runs out and another worker takes over.
    taken_over = outbox.claim_next(NOW + timedelta(seconds=61), lease_seconds=60)
    assert taken_over is not None
    assert taken_over.dispatch_id == stalled.dispatch_id
    assert taken_over.claimed_at != stalled.claimed_at

    with pytest.raises(ValueError, match="claim is not active"):
        outbox.mark_sent("message-1", stalled.claimed_at, NOW + timedelta(seconds=70))
    with pytest.raises(ValueError, match="claim is not active"):
        outbox.release("message-1", stalled.claimed_at, NOW + timedelta(seconds=70), "late", 15)

    # And the worker that does hold the claim can still finish.
    outbox.mark_sent("message-1", taken_over.claimed_at, NOW + timedelta(seconds=71))
    assert outbox.get("message-1").status == "SENT"


def test_two_publishers_do_not_both_claim_one_dispatch(postgres_dsn) -> None:
    """Two masters running at once must not send the same work twice in the
    same instant. The lease is what stops them, and only one claim wins."""
    outbox = PostgresDispatchOutbox(postgres_dsn)
    outbox.enqueue(dispatch())

    first = outbox.claim_next(NOW, lease_seconds=60)
    second = outbox.claim_next(NOW, lease_seconds=60)

    assert first is not None
    assert second is None, "a claimed dispatch must not be claimable again inside its lease"


def test_a_dispatch_sent_before_the_crash_is_not_sent_again(postgres_dsn) -> None:
    """The other half of the lost acknowledgement: the ack arrived, the record
    was marked, and then the process died. A restart must not resend."""
    outbox = PostgresDispatchOutbox(postgres_dsn)
    outbox.enqueue(dispatch())

    class Bus:
        def __init__(self):
            self.delivered = []

        def publish(self, topic, key, value):
            self.delivered.append((topic, key, value))

    bus = Bus()
    publisher = DispatchPublisher(outbox, bus)
    assert publisher.run_once(NOW) == DispatchPublisherRun(1, 1, 0)

    # A restart: a fresh publisher over the same outbox.
    restarted = DispatchPublisher(outbox, bus)
    assert restarted.run_once(NOW + timedelta(minutes=5)) == DispatchPublisherRun(0, 0, 0)
    assert len(bus.delivered) == 1, "a dispatch already sent was sent again after a restart"


def test_enqueueing_the_same_dispatch_twice_is_one_dispatch(postgres_dsn) -> None:
    """A retried enqueue — the caller did not hear that the first one landed —
    must not become a second message on the bus."""
    outbox = PostgresDispatchOutbox(postgres_dsn)
    outbox.enqueue(dispatch())
    outbox.enqueue(dispatch())

    class Bus:
        def __init__(self):
            self.delivered = []

        def publish(self, topic, key, value):
            self.delivered.append((topic, key, value))

    bus = Bus()
    assert DispatchPublisher(outbox, bus).run_once(NOW) == DispatchPublisherRun(1, 1, 0)
    assert len(bus.delivered) == 1
