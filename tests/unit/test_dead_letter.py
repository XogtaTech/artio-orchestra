from datetime import datetime, timezone
from pathlib import Path

import pytest

from artio_orchestra_core import ContractCodec
from artio_orchestra_kafka import DeadLetterPublisher, InMemoryBus, TopicNames


REPOSITORY_ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 7, 29, 18, 0, tzinfo=timezone.utc)


def test_quarantine_publishes_typed_record_before_acknowledging_source() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    source = bus.publish(TopicNames.work("xogta", "finance"), "finance", b"invalid")
    publisher = DeadLetterPublisher("xogta", bus, codec, clock=lambda: NOW)

    value = publisher.quarantine(source, "agent-a", ValueError("bad\n dispatch"))

    encoded = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    assert codec.decode_dead_letter(encoded.value) == value
    assert value.error_message == "bad dispatch"
    assert value.payload == b"invalid"
    assert bus.poll(source.topic, "agent-a") is None


def test_quarantine_does_not_acknowledge_when_dead_letter_publish_fails() -> None:
    class FailingBus(InMemoryBus):
        def publish(self, topic, key, value):
            if topic.endswith(".dead-letter"):
                raise RuntimeError("broker unavailable")
            return super().publish(topic, key, value)

    bus = FailingBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    source = bus.publish(TopicNames.outcomes("xogta"), "finance", b"invalid")
    publisher = DeadLetterPublisher("xogta", bus, codec, clock=lambda: NOW)

    with pytest.raises(RuntimeError, match="broker unavailable"):
        publisher.quarantine(source, "master", ValueError("bad outcome"))

    assert bus.poll(source.topic, "master") == source