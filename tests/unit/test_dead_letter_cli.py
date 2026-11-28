from datetime import datetime, timezone
import hashlib
from pathlib import Path
from uuid import uuid4

import pytest

from artio_orchestra_cli.dead_letters import process_dead_letters
from artio_orchestra_core import ContractCodec, DeadLetter
from artio_orchestra_kafka import InMemoryBus, TopicNames


ROOT = Path(__file__).parents[2]


def quarantine(bus, codec, source_topic="artio-orchestra.xogta.finance.work.dispatch"):
    dead_letter = DeadLetter(
        dead_letter_id=str(uuid4()),
        tenant_id="xogta",
        source_topic=source_topic,
        source_key="finance",
        source_partition=2,
        source_offset=41,
        consumer_group="artio-orchestra-agent-finance",
        failed_at=datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc),
        error_type="ContractDecodeError",
        error_message="invalid work dispatch",
        payload=b"original-avro-bytes",
    )
    bus.publish(
        TopicNames.dead_letters("xogta"),
        dead_letter.source_key,
        codec.encode(dead_letter),
    )
    return dead_letter


def test_inspection_reports_redacted_metadata_without_replay() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    dead_letter = quarantine(bus, codec)

    records = process_dead_letters(
        bus, codec, "xogta", "artio-orchestra-dead-letter-operator-inspect", 10
    )

    assert records == [{
        "dead_letter_id": dead_letter.dead_letter_id,
        "tenant_id": "xogta",
        "source_topic": dead_letter.source_topic,
        "source_key": "finance",
        "source_partition": 2,
        "source_offset": 41,
        "consumer_group": "artio-orchestra-agent-finance",
        "failed_at": "2026-07-31T13:00:00+00:00",
        "error_type": "ContractDecodeError",
        "error_message": "invalid work dispatch",
        "payload_size": 19,
        "payload_sha256": hashlib.sha256(b"original-avro-bytes").hexdigest(),
        "replayed": False,
    }]
    assert bus.poll(dead_letter.source_topic, "source-inspection") is None


def test_replay_preserves_original_topic_key_and_payload() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    dead_letter = quarantine(bus, codec)

    records = process_dead_letters(
        bus, codec, "xogta", "artio-orchestra-dead-letter-operator-replay", 1, replay=True
    )

    replayed = bus.poll(dead_letter.source_topic, "source-inspection")
    assert records[0]["replayed"] is True
    assert replayed.key == dead_letter.source_key
    assert replayed.value == dead_letter.payload


def test_replay_publish_failure_leaves_dead_letter_unacknowledged() -> None:
    class FailingReplayBus(InMemoryBus):
        def publish(self, topic, key, value):
            if topic.endswith(".work.dispatch"):
                raise RuntimeError("broker unavailable")
            return super().publish(topic, key, value)

    bus = FailingReplayBus()
    codec = ContractCodec(ROOT)
    quarantine(bus, codec)

    with pytest.raises(RuntimeError, match="broker unavailable"):
        process_dead_letters(
            bus, codec, "xogta", "artio-orchestra-dead-letter-operator-replay", 1,
            replay=True,
        )

    assert bus.poll(
        TopicNames.dead_letters("xogta"), "artio-orchestra-dead-letter-operator-replay"
    ) is not None


def test_replay_rejects_source_topic_outside_tenant_namespace() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    quarantine(bus, codec, "artio-orchestra.other.finance.work.dispatch")

    with pytest.raises(ValueError, match="outside the tenant namespace"):
        process_dead_letters(
            bus, codec, "xogta", "artio-orchestra-dead-letter-operator-replay", 1,
            replay=True,
        )