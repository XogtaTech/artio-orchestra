from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from artio_orchestra_agent import (
    CancellationConsumer,
    DriverRegistry,
    DriverResult,
    ManagedServiceDriver,
    OutcomeReporter,
    RemoteStatus,
    WorkConsumer,
)
from artio_orchestra_agent.drivers import LocalCommandDriver
from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_core import CancelExecution, ContractCodec, OutcomeStatus, RuntimeType
from artio_orchestra_kafka import (
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    InMemoryBus,
    TopicNames,
)
from artio_orchestra_kafka.postgres_retry import PostgresConsumerRetryStore


ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)


class RemoteClient:
    def __init__(self):
        self.cancellations = []

    def submit(self, target_ref, identity_ref, extra_attributes, request_id=""):
        raise AssertionError("cancellation must not submit")

    def poll_status(self, handle):
        return RemoteStatus.RUNNING

    def fetch_result(self, handle):
        return DriverResult(exit_code=1)

    def cancel(self, handle):
        self.cancellations.append(handle)


def command(target_agent="finance-agent-a") -> CancelExecution:
    return CancelExecution(
        command_id=str(uuid4()),
        target_message_id=str(uuid4()),
        tenant_id="xogta",
        project_id="finance",
        target_agent_id=target_agent,
        job_id="daily-ledger",
        run_id="run-1",
        requested_by="alice",
        requested_at=NOW,
        reason="operator request",
    )


def test_cancellation_uses_persisted_handle_and_reports_terminal_outcome(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    store = PostgresExecutionStore(postgres_dsn)
    value = command()
    started_at = datetime.now(timezone.utc) - timedelta(minutes=1)
    store.start(
        value.target_message_id, value.run_id, RuntimeType.DATABRICKS, started_at
    )
    store.attach_remote_handle(
        value.target_message_id, RuntimeType.DATABRICKS, "remote-42"
    )
    client = RemoteClient()
    driver = ManagedServiceDriver({RuntimeType.DATABRICKS: client}, store)
    drivers = DriverRegistry()
    drivers.register(driver.runtime_types, driver)
    worker = WorkConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec,
        LocalCommandDriver(), OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=drivers, execution_store=store,
    )
    consumer = CancellationConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec, worker
    )
    bus.publish(TopicNames.control("xogta", "finance"), "finance", codec.encode(value))

    outcome = consumer.process_once()

    assert outcome is not None
    assert outcome.status is OutcomeStatus.CANCELLED
    assert outcome.envelope.correlation_id == value.target_message_id
    assert client.cancellations == ["remote-42"]
    assert store.get(value.target_message_id).status == "COMPLETED"


def test_cancellation_after_natural_completion_preserves_terminal_outcome(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    store = PostgresExecutionStore(postgres_dsn)
    value = command()
    started_at = datetime.now(timezone.utc) - timedelta(minutes=1)
    store.start(
        value.target_message_id, value.run_id, RuntimeType.DATABRICKS, started_at
    )
    store.attach_remote_handle(
        value.target_message_id, RuntimeType.DATABRICKS, "remote-42"
    )
    store.complete(value.target_message_id, datetime.now(timezone.utc))
    client = RemoteClient()
    driver = ManagedServiceDriver({RuntimeType.DATABRICKS: client}, store)
    drivers = DriverRegistry()
    drivers.register(driver.runtime_types, driver)
    worker = WorkConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec,
        LocalCommandDriver(), OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=drivers, execution_store=store,
    )
    consumer = CancellationConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec, worker
    )
    bus.publish(TopicNames.control("xogta", "finance"), "finance", codec.encode(value))

    assert consumer.process_once() is None
    assert client.cancellations == []
    assert bus.poll(TopicNames.outcomes("xogta"), "inspection") is None
    assert store.get(value.target_message_id).status == "COMPLETED"


def test_cancellation_for_another_agent_is_acknowledged_without_action() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    value = command("finance-agent-b")

    class Handler:
        def cancel_execution(self, command):
            raise AssertionError("wrong Agent must not cancel")

    consumer = CancellationConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec, Handler()
    )
    bus.publish(TopicNames.control("xogta", "finance"), "finance", codec.encode(value))

    assert consumer.process_once() is None
    assert consumer.process_once() is None


def test_cancellation_consumer_quarantines_malformed_command() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)

    class Handler:
        def cancel_execution(self, command):
            raise AssertionError("malformed command must not execute")

    consumer = CancellationConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec, Handler()
    )
    bus.publish(TopicNames.control("xogta", "finance"), "finance", b"not-avro")

    assert consumer.process_once() is None
    record = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    assert codec.decode_dead_letter(record.value).payload == b"not-avro"
    assert consumer.process_once() is None


def test_cancellation_consumer_quarantines_after_retry_exhaustion(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    value = command()

    class Handler:
        def cancel_execution(self, command):
            raise RuntimeError("provider unavailable")

    retry_store = PostgresConsumerRetryStore(postgres_dsn)
    retries = ConsumerRetryCoordinator(
        retry_store, ConsumerRetrySettings(max_attempts=1)
    )
    consumer = CancellationConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec, Handler(),
        retry_coordinator=retries,
    )
    source = bus.publish(
        TopicNames.control("xogta", "finance"), "finance", codec.encode(value)
    )

    assert consumer.process_once() is None

    dead_letter_record = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    dead_letter = codec.decode_dead_letter(dead_letter_record.value)
    assert dead_letter.error_type == "ConsumerRetriesExhausted"
    assert retry_store.get(
        source, "artio-orchestra-agent-finance-agent-a-control"
    ).status == "COMPLETED"  # in the dead letters, so done with
    assert bus.poll(source.topic, "artio-orchestra-agent-finance-agent-a-control") is None