from datetime import datetime, timedelta, timezone
from pathlib import Path

from artio_orchestra_agent import ChildHeartbeatReporter
from artio_orchestra_core import ContractCodec
from artio_orchestra_kafka import (
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    InMemoryBus,
    TopicNames,
)
from artio_orchestra_master.consumer_retries import PostgresConsumerRetryStore
from artio_orchestra_master import ChildHealthStatus, HeartbeatConsumer, PostgresHeartbeatStore


REPOSITORY_ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 7, 29, 12, 0, tzinfo=timezone.utc)


def reporter(bus, codec):
    return ChildHeartbeatReporter(
        agent_id="finance-agent-a",
        tenant_id="xogta",
        project_id="finance",
        child_airflow_ref="finance-child",
        bus=bus,
        codec=codec,
        airflow_version="3.2.2",
        executor="KubernetesExecutor",
        triggerer_enabled=True,
        generic_dag_version="1.0.0",
    )


def test_heartbeat_flows_from_agent_to_master_projection(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    store = PostgresHeartbeatStore(postgres_dsn)
    consumer = HeartbeatConsumer("xogta", bus, codec, store)

    published = reporter(bus, codec).publish(NOW)
    consumed = consumer.process_once()

    assert consumed == published
    assert store.list_for_project("finance") == [
        store.list_for_project("finance")[0]
    ]
    record = store.list_for_project("finance")[0]
    assert record.child_airflow_ref == "finance-child"
    assert record.agent_id == "finance-agent-a"
    assert record.reported_at == NOW
    assert record.airflow_version == "3.2.2"
    assert record.executor == "KubernetesExecutor"
    assert record.triggerer_enabled is True
    assert record.generic_dag_version == "1.0.0"
    assert consumer.process_once() is None


def test_heartbeat_projection_ignores_out_of_order_reports(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    store = PostgresHeartbeatStore(postgres_dsn)
    consumer = HeartbeatConsumer("xogta", bus, codec, store)
    heartbeat_reporter = reporter(bus, codec)

    heartbeat_reporter.publish(NOW)
    heartbeat_reporter.publish(NOW - timedelta(minutes=1))
    consumer.process_once()
    consumer.process_once()

    assert store.list_for_project("finance")[0].reported_at == NOW


def test_heartbeat_projection_classifies_routed_children(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    store = PostgresHeartbeatStore(postgres_dsn)
    heartbeat_reporter = reporter(bus, codec)
    heartbeat_reporter.publish(NOW)
    HeartbeatConsumer("xogta", bus, codec, store).process_once()

    healthy = store.health_for_project(
        "finance",
        ("unreported-child", "finance-child"),
        NOW + timedelta(seconds=90),
        timedelta(seconds=90),
    )
    stale = store.health_for_project(
        "finance",
        ("finance-child",),
        NOW + timedelta(seconds=91),
        timedelta(seconds=90),
    )

    assert [item.child_airflow_ref for item in healthy] == ["finance-child", "unreported-child"]
    assert healthy[0].status == ChildHealthStatus.HEALTHY
    assert healthy[0].agent_id == "finance-agent-a"
    assert healthy[1].status == ChildHealthStatus.UNREPORTED
    assert healthy[1].reported_at is None
    assert stale[0].status == ChildHealthStatus.STALE


def test_heartbeat_projection_treats_naive_persisted_times_as_utc(postgres_dsn) -> None:
    store = PostgresHeartbeatStore(postgres_dsn)
    store._connection.execute(
        """
        INSERT INTO child_heartbeats VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """,
        ("finance", "legacy-child", "agent-a", NOW.replace(tzinfo=None).isoformat(),
         "3.2.2", "KubernetesExecutor", 1, "1.0.0"),
    )

    health = store.health_for_project(
        "finance", ("legacy-child",), NOW, timedelta(seconds=90),
    )

    assert health[0].status == ChildHealthStatus.HEALTHY
    assert health[0].reported_at == NOW


def test_heartbeat_consumer_quarantines_project_key_mismatch(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    store = PostgresHeartbeatStore(postgres_dsn)
    heartbeat = reporter(bus, codec).publish(NOW)
    topic = "artio-orchestra.xogta.child-heartbeats"
    encoded = codec.encode(heartbeat)
    other_bus = InMemoryBus()
    other_bus.publish(topic, "other-project", encoded)

    consumer = HeartbeatConsumer("xogta", other_bus, codec, store)

    assert consumer.process_once() is None
    dead_letter = other_bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    decoded = codec.decode_dead_letter(dead_letter.value)
    assert decoded.source_topic == topic
    assert decoded.error_message == "heartbeat project does not match Kafka record key"
    assert consumer.process_once() is None


def test_heartbeat_consumer_quarantines_after_retry_exhaustion(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    source_heartbeat = reporter(bus, codec).publish(NOW)

    class FailingStore:
        def record(self, heartbeat):
            raise RuntimeError("database unavailable")

    retry_store = PostgresConsumerRetryStore(postgres_dsn)
    retries = ConsumerRetryCoordinator(
        retry_store, ConsumerRetrySettings(max_attempts=1)
    )
    consumer = HeartbeatConsumer(
        "xogta", bus, codec, FailingStore(), retry_coordinator=retries
    )

    assert consumer.process_once() is None

    dead_letter_record = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    dead_letter = codec.decode_dead_letter(dead_letter_record.value)
    assert dead_letter.error_type == "ConsumerRetriesExhausted"
    source = bus.poll(TopicNames.heartbeats("xogta"), "inspection")
    assert codec.decode_heartbeat(source.value) == source_heartbeat
    assert retry_store.get(source, "artio-orchestra-master-heartbeats").status == "EXHAUSTED"
    assert bus.poll(source.topic, "artio-orchestra-master-heartbeats") is None