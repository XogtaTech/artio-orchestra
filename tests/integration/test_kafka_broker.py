import os
import time
from contextlib import contextmanager
from pathlib import Path
from uuid import uuid4

import pytest

from artio_orchestra_agent.heartbeat import ChildHeartbeatReporter
from artio_orchestra_core import ContractCodec
from artio_orchestra_kafka import (
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    KafkaBus,
    KafkaClientConfig,
    TopicNames,
)
from artio_orchestra_master.consumer_retries import PostgresConsumerRetryStore
from artio_orchestra_master.heartbeats import HeartbeatConsumer, PostgresHeartbeatStore


BOOTSTRAP = os.environ.get("ARTIO_ORCHESTRA_TEST_KAFKA_BOOTSTRAP", "").strip()
pytestmark = pytest.mark.skipif(
    not BOOTSTRAP,
    reason="ARTIO_ORCHESTRA_TEST_KAFKA_BOOTSTRAP is required for broker-backed validation",
)

REPOSITORY_ROOT = Path(__file__).parents[2]


def kafka_config() -> KafkaClientConfig:
    return KafkaClientConfig(
        bootstrap_servers=BOOTSTRAP,
        client_id="artio-orchestra-g15-integration",
        security_protocol="PLAINTEXT",
    )


@contextmanager
def provision_topics(*topics: str):
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient(kafka_config().common_properties())
    futures = admin.create_topics([
        NewTopic(topic, num_partitions=1, replication_factor=1)
        for topic in topics
    ])
    for topic, future in futures.items():
        try:
            future.result(10)
        except Exception as error:
            raise AssertionError("failed to provision Kafka topic {}: {}".format(topic, error)) from error
    try:
        yield
    finally:
        for future in admin.delete_topics(list(topics), operation_timeout=10).values():
            try:
                future.result(10)
            except Exception:
                pass


def poll_required(bus, topic: str, group: str):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        record = bus.poll(topic, group)
        if record is not None:
            return record
    raise AssertionError("timed out waiting for Kafka record on {}".format(topic))


def process_until_dead_letter(consumer, bus, topic: str, group: str):
    deadline = time.monotonic() + 10
    while time.monotonic() < deadline:
        consumer.process_once()
        record = bus.poll(topic, group)
        if record is not None:
            return record
    raise AssertionError("timed out waiting for Kafka record on {}".format(topic))


def test_real_kafka_quarantines_malformed_heartbeat(postgres_dsn) -> None:
    tenant = "g15-{}".format(uuid4().hex[:12])
    project = "finance"
    bus = KafkaBus(kafka_config(), poll_timeout_seconds=0.2)
    codec = ContractCodec(REPOSITORY_ROOT)
    store = PostgresHeartbeatStore(postgres_dsn)
    consumer_group = "g15-malformed-{}".format(uuid4().hex)
    dead_letter_group = "g15-malformed-dlq-{}".format(uuid4().hex)
    topic = TopicNames.heartbeats(tenant)
    dead_letter_topic = TopicNames.dead_letters(tenant)

    with provision_topics(topic, dead_letter_topic):
        try:
            bus.publish(topic, project, b"not-an-avro-record")
            consumer = HeartbeatConsumer(tenant, bus, codec, store, consumer_group)

            dead_letter = codec.decode_dead_letter(
                process_until_dead_letter(
                    consumer, bus, dead_letter_topic, dead_letter_group,
                ).value
            )
            assert dead_letter.source_topic == topic
            assert dead_letter.error_type in {"ContractDecodeError", "ValueError"}
            assert store.list_for_project(project) == []
        finally:
            bus.close()
            store.close()


def test_real_kafka_quarantines_after_durable_retry_exhaustion(postgres_dsn) -> None:
    tenant = "g15-{}".format(uuid4().hex[:12])
    project = "finance"
    bus = KafkaBus(kafka_config(), poll_timeout_seconds=0.2)
    codec = ContractCodec(REPOSITORY_ROOT)
    retry_store = PostgresConsumerRetryStore(postgres_dsn)
    retries = ConsumerRetryCoordinator(
        retry_store,
        ConsumerRetrySettings(max_attempts=1),
    )
    dead_letter_group = "g15-retry-dlq-{}".format(uuid4().hex)
    topic = TopicNames.heartbeats(tenant)
    dead_letter_topic = TopicNames.dead_letters(tenant)
    reporter = ChildHeartbeatReporter(
        "finance-agent-a", tenant, project, "finance-child", bus, codec,
    )

    class FailingStore:
        def record(self, heartbeat):
            raise RuntimeError("database unavailable")

    with provision_topics(topic, dead_letter_topic):
        try:
            source = reporter.publish()
            consumer_group = "g15-retry-{}".format(uuid4().hex)
            consumer = HeartbeatConsumer(
                tenant,
                bus,
                codec,
                FailingStore(),
                consumer_group,
                retry_coordinator=retries,
            )

            dead_letter_record = process_until_dead_letter(
                consumer, bus, dead_letter_topic, dead_letter_group,
            )
            dead_letter = codec.decode_dead_letter(dead_letter_record.value)
            assert dead_letter.source_topic == topic
            assert dead_letter.error_type == "ConsumerRetriesExhausted"
            source_record = poll_required(bus, topic, "g15-source-{}".format(uuid4().hex))
            assert codec.decode_heartbeat(source_record.value) == source
        finally:
            bus.close()
            retry_store.close()
