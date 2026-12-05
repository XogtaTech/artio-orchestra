from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from artio_orchestra_core import ContractCodec, Envelope, MessageType, Outcome, OutcomeStatus
from artio_orchestra_kafka import (
    BusRecord,
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    InMemoryBus,
    TopicNames,
)
from artio_orchestra_master.consumer_retries import PostgresConsumerRetryStore
from artio_orchestra_master.outcomes import OutcomeConsumer
from artio_orchestra_master.governance import GovernanceEvidenceRejected, RemoteAttestationMissing


ROOT = Path(__file__).parents[2]


def test_redelivered_outcome_is_acked_without_duplicate_run_history() -> None:
    at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    value = Outcome(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL,
            timestamp=at,
            source="finance-agent",
            target="master.outcome-consumer",
            project_id="finance",
            tenant_id="xogta",
        ),
        job_id="daily-ledger",
        run_id="run-1",
        status=OutcomeStatus.SUCCESS,
        started_at=at,
        ended_at=at,
        exit_code=0,
    )

    class Bus:
        acknowledgements = 0

        def poll(self, topic, group):
            return BusRecord(topic, "finance", b"outcome", 0)

        def acknowledge(self, record, group):
            self.acknowledgements += 1

    class Codec:
        def decode_outcome(self, payload):
            return value

    class Sink:
        calls = 0

        def record_outcome(self, outcome):
            self.calls += 1
            return self.calls == 1

    bus = Bus()
    class Actions:
        calls = 0

        def execute(self, outcome):
            self.calls += 1

    actions = Actions()
    class Trends:
        calls = 0

        def record_outcome(self, outcome):
            self.calls += 1

    trends = Trends()
    consumer = OutcomeConsumer(
        "xogta", bus, Codec(), state_sink=Sink(), action_executor=actions,
        trend_sink=trends,
    )

    assert consumer.process_once() == value
    assert consumer.process_once() == value

    state = consumer.runs[value.envelope.correlation_id]
    assert state.outcomes == [value]
    assert bus.acknowledgements == 2
    assert actions.calls == 2
    assert trends.calls == 2


def test_outcome_consumer_quarantines_malformed_contract() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    bus.publish(TopicNames.outcomes("xogta"), "finance", b"not-avro")

    consumer = OutcomeConsumer("xogta", bus, codec)

    assert consumer.process_once() is None
    record = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    assert codec.decode_dead_letter(record.value).payload == b"not-avro"
    assert consumer.process_once() is None


def test_outcome_consumer_retries_state_failure_without_quarantine() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    value = Outcome(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL, timestamp=at,
            source="agent", target="master", project_id="finance", tenant_id="xogta",
        ),
        job_id="daily-ledger", run_id="run-1", status=OutcomeStatus.SUCCESS,
    )
    source = bus.publish(TopicNames.outcomes("xogta"), "finance", codec.encode(value))

    class FailingSink:
        def record_outcome(self, outcome):
            raise RuntimeError("database unavailable")

    consumer = OutcomeConsumer("xogta", bus, codec, state_sink=FailingSink())

    with pytest.raises(RuntimeError, match="database unavailable"):
        consumer.process_once()
    assert bus.poll(source.topic, "artio-orchestra-master-outcomes") == source
    assert bus.poll(TopicNames.dead_letters("xogta"), "inspection") is None


def test_outcome_consumer_imports_governance_before_acknowledgement() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    value = Outcome(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL, timestamp=at,
            source="agent", target="master", project_id="finance", tenant_id="xogta",
        ),
        job_id="daily-ledger", run_id="run-1", status=OutcomeStatus.SUCCESS,
    )
    source = bus.publish(TopicNames.outcomes("xogta"), "finance", codec.encode(value))

    class FailingImporter:
        def import_outcome(self, outcome):
            raise RuntimeError("evidence store unavailable")

    consumer = OutcomeConsumer(
        "xogta", bus, codec, governance_importer=FailingImporter()
    )

    with pytest.raises(RuntimeError, match="evidence store unavailable"):
        consumer.process_once()
    assert bus.poll(source.topic, "artio-orchestra-master-outcomes") == source


def test_outcome_consumer_quarantines_rejected_governance() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    value = Outcome(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL, timestamp=at,
            source="agent", target="master", project_id="finance", tenant_id="xogta",
        ),
        job_id="daily-ledger", run_id="run-1", status=OutcomeStatus.SUCCESS,
    )
    bus.publish(TopicNames.outcomes("xogta"), "finance", codec.encode(value))

    class RejectingImporter:
        def import_outcome(self, outcome):
            raise GovernanceEvidenceRejected("signature is invalid")

    consumer = OutcomeConsumer(
        "xogta", bus, codec, governance_importer=RejectingImporter()
    )

    assert consumer.process_once() is None
    dead_letter = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    assert codec.decode_dead_letter(dead_letter.value).error_type == (
        "GovernanceEvidenceRejected"
    )
    assert consumer.process_once() is None


def test_outcome_consumer_preserves_missing_attestation_category() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    value = Outcome(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL, timestamp=at,
            source="agent", target="master", project_id="finance", tenant_id="xogta",
        ),
        job_id="daily-ledger", run_id="run-1", status=OutcomeStatus.SUCCESS,
    )
    bus.publish(TopicNames.outcomes("xogta"), "finance", codec.encode(value))

    class RejectingImporter:
        def import_outcome(self, outcome):
            raise RemoteAttestationMissing("managed runtime did not attest")

    consumer = OutcomeConsumer(
        "xogta", bus, codec, governance_importer=RejectingImporter()
    )

    assert consumer.process_once() is None
    dead_letter = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    assert codec.decode_dead_letter(dead_letter.value).error_type == (
        "RemoteAttestationMissing"
    )
    assert consumer.process_once() is None


def test_outcome_consumer_quarantines_after_durable_retry_exhaustion(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    value = Outcome(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL, timestamp=at,
            source="agent", target="master", project_id="finance", tenant_id="xogta",
        ),
        job_id="daily-ledger", run_id="run-1", status=OutcomeStatus.SUCCESS,
    )
    source = bus.publish(TopicNames.outcomes("xogta"), "finance", codec.encode(value))

    class FailingSink:
        def record_outcome(self, outcome):
            raise RuntimeError("database unavailable")

    retry_store = PostgresConsumerRetryStore(postgres_dsn)
    retries = ConsumerRetryCoordinator(
        retry_store,
        ConsumerRetrySettings(max_attempts=2, base_backoff_seconds=1),
        clock=lambda: at,
        sleeper=lambda seconds: None,
    )
    consumer = OutcomeConsumer(
        "xogta", bus, codec, state_sink=FailingSink(), retry_coordinator=retries
    )

    with pytest.raises(RuntimeError, match="database unavailable"):
        consumer.process_once()
    assert consumer.process_once() is None

    dead_letter = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    decoded = codec.decode_dead_letter(dead_letter.value)
    assert decoded.source_topic == source.topic
    assert decoded.source_offset == source.offset
    assert decoded.error_type == "ConsumerRetriesExhausted"
    assert "2 attempt(s) exhausted" in decoded.error_message
    assert retry_store.get(source, "artio-orchestra-master-outcomes").status == "EXHAUSTED"
    assert bus.poll(source.topic, "artio-orchestra-master-outcomes") is None
