from datetime import datetime, timezone
import hashlib
import json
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

# ── on the PostgreSQL transport ────────────────────────────────────────────


@pytest.fixture
def postgres_transport(postgres_dsn, tmp_path, monkeypatch):
    from artio_orchestra_kafka.postgres_bus import PostgresBus

    dsn_file = tmp_path / "bus-dsn"
    dsn_file.write_text(postgres_dsn)
    dsn_file.chmod(0o600)
    monkeypatch.setenv("ARTIO_ORCHESTRA_TRANSPORT", "postgres")
    monkeypatch.setenv("ARTIO_ORCHESTRA_BUS_DATABASE_FILE", str(dsn_file))
    return PostgresBus(postgres_dsn, idle_pause_seconds=0)


def dead_letter_command(capsys, *arguments):
    from artio_orchestra_cli.app import main

    code = main(["dead-letter", *arguments, "--tenant-id", "xogta", "--repository-root", str(ROOT), "--json"])
    captured = capsys.readouterr()
    return code, json.loads(captured.out) if code == 0 else captured.err


def test_the_postgres_transport_replays_a_dead_letter(postgres_transport, capsys) -> None:
    dead_letter = quarantine(postgres_transport, ContractCodec(ROOT))

    code, [record] = dead_letter_command(capsys, "replay")

    assert (code, record["dead_letter_id"], record["replayed"]) == (0, dead_letter.dead_letter_id, True)
    assert postgres_transport.poll(dead_letter.source_topic, "agent").value == dead_letter.payload
    # Replayed once: the next replay, and what inspect lists, start after it.
    assert dead_letter_command(capsys, "replay") == (0, [])
    assert dead_letter_command(capsys, "inspect") == (0, [])


def test_inspecting_on_postgres_leaves_the_dead_letters_as_they_are(postgres_transport, capsys) -> None:
    quarantine(postgres_transport, ContractCodec(ROOT))

    first = dead_letter_command(capsys, "inspect")
    assert dead_letter_command(capsys, "inspect") == first
    assert len(first[1]) == 1
    # No group reads the topic, so the retention purge still keeps it.
    assert not postgres_transport.has_group(TopicNames.dead_letters("xogta"), "artio-orchestra-dead-letter-operator-inspect")


def test_one_dead_letter_is_replayed_and_the_others_are_left(postgres_transport, capsys) -> None:
    codec = ContractCodec(ROOT)
    quarantine(postgres_transport, codec, "artio-orchestra.xogta.finance.work.dispatch")
    wanted = quarantine(postgres_transport, codec, "artio-orchestra.xogta.outcomes")

    code, records = dead_letter_command(capsys, "replay", "--dead-letter-id", wanted.dead_letter_id)

    assert code == 0 and [item["dead_letter_id"] for item in records] == [wanted.dead_letter_id]
    assert postgres_transport.poll("artio-orchestra.xogta.finance.work.dispatch", "agent") is None
    assert postgres_transport.poll("artio-orchestra.xogta.outcomes", "master").value == wanted.payload
    assert len(dead_letter_command(capsys, "inspect")[1]) == 2
    code, error = dead_letter_command(capsys, "replay", "--dead-letter-id", "no-such-id")
    assert code == 1 and "no dead letter no-such-id" in error


def test_one_dead_letter_by_id_is_refused_on_kafka() -> None:
    with pytest.raises(ValueError, match="PostgreSQL transport"):
        process_dead_letters(InMemoryBus(), ContractCodec(ROOT), "xogta", "g", 1, replay=True, dead_letter_id="x")
