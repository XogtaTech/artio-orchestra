import os
import time
from contextlib import contextmanager
from dataclasses import replace
from pathlib import Path
from uuid import uuid4

import pytest

from artio_orchestra_agent import DriverResult, OutcomeReporter, WorkConsumer
from artio_orchestra_agent.heartbeat import ChildHeartbeatReporter
from artio_orchestra_core import ContractCodec, OutcomeStatus
from artio_orchestra_kafka import (
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    KafkaBus,
    KafkaClientConfig,
    TopicNames,
)
from artio_orchestra_kafka.outcome_size import publish_outcome
from artio_orchestra_master.consumer_retries import PostgresConsumerRetryStore
from artio_orchestra_master.heartbeats import HeartbeatConsumer, PostgresHeartbeatStore
from tests.integration.test_local_orchestration import work_request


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


def wait_for_topics(admin, *topics: str) -> None:
    """The controller answers before the broker has heard of the topic."""
    deadline = time.monotonic() + 15
    while time.monotonic() < deadline:
        known = admin.list_topics(timeout=10).topics
        if all(
            topic in known and known[topic].error is None and known[topic].partitions
            and all(partition.leader >= 0 for partition in known[topic].partitions.values())
            for topic in topics
        ):
            return
        time.sleep(0.1)
    raise AssertionError("Kafka never made the topics available: {}".format(topics))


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
    wait_for_topics(admin, *topics)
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


def _bus(**properties):
    """A process: its own consumers, some of whose settings the test shortens."""
    from confluent_kafka import Consumer, Producer

    config = kafka_config()
    return KafkaBus(
        config, Producer(config.producer_properties()),
        lambda settings: Consumer({**settings, **properties}), poll_timeout_seconds=0.2)


def _drain(bus, topic, group, seconds=6.0):
    records, deadline = [], time.monotonic() + seconds
    while time.monotonic() < deadline:
        record = bus.poll(topic, group)
        if record is not None:
            records.append(record)
            deadline = time.monotonic() + 2
    return records


def test_real_kafka_does_not_commit_past_a_record_still_in_hand() -> None:
    """An offset covers every record before it, and an Agent finishes its runs
    in any order: a later one's commit must not take an earlier one with it."""
    topic, group = "in-hand-{}".format(uuid4().hex), "group-{}".format(uuid4().hex)
    with provision_topics(topic):
        first = _bus()
        for value in (b"0", b"1", b"2"):
            first.publish(topic, "p", value)
        records = [poll_required(first, topic, group) for _ in range(3)]
        first.acknowledge(records[1], group)
        first.close()  # it stops with 0 and 2 in hand

        second = _bus()
        records = _drain(second, topic, group)
        assert [record.value for record in records] == [b"0", b"1", b"2"]
        for index in (2, 1, 0):
            second.acknowledge(records[index], group)
        second.close()

        third = _bus()
        try:
            assert _drain(third, topic, group) == []  # and all are committed now
        finally:
            third.close()


def test_real_kafka_redelivers_a_long_run_when_a_later_one_finished_first() -> None:
    codec, tenant, finished = ContractCodec(REPOSITORY_ROOT), "g15-{}".format(uuid4().hex[:12]), []
    topic, works = TopicNames.work(tenant, "finance"), []
    for _ in range(2):
        work = work_request()
        works.append(replace(
            work, envelope=replace(work.envelope, tenant_id=tenant, target="finance-agent-a"),
            launch_spec=replace(work.launch_spec, runtime_identity_ref="irsa:finance-runner")))
    long_run = works[0].envelope.message_id

    class Driver:
        def __init__(self, patient):
            self.patient = patient

        def advance(self, plan):
            if plan.message_id == long_run and self.patient:
                return None  # still running
            finished.append(plan.message_id)
            return DriverResult(exit_code=0)

        def cancel(self, message_id):
            pass

    def agent(patient):
        bus = _bus()
        return bus, WorkConsumer(
            "finance-agent-a", tenant, "finance", bus, codec, Driver(patient),
            OutcomeReporter("finance-agent-a", bus, codec, tenant_id=tenant))

    def until(consumer, message_id):
        deadline = time.monotonic() + 20
        while message_id not in finished and time.monotonic() < deadline:
            consumer.process_once()

    with provision_topics(topic, TopicNames.outcomes(tenant)):
        bus, consumer = agent(patient=True)
        for work in works:
            bus.publish(topic, "finance", codec.encode(work))
        until(consumer, works[1].envelope.message_id)
        assert finished == [works[1].envelope.message_id]
        bus.close()  # the Agent stops while the long run is under way
        bus, consumer = agent(patient=False)
        try:
            until(consumer, long_run)
            assert long_run in finished
        finally:
            bus.close()


def test_real_kafka_loses_nothing_when_a_partition_moves_with_a_record_in_hand() -> None:
    from confluent_kafka.admin import AdminClient, NewTopic

    topic, group = "rebalance-{}".format(uuid4().hex), "group-{}".format(uuid4().hex)
    admin = AdminClient(kafka_config().common_properties())
    admin.create_topics([NewTopic(topic, num_partitions=2, replication_factor=1)])[topic].result(10)
    wait_for_topics(admin, topic)
    first, second = _bus(), _bus()
    try:
        from confluent_kafka import Producer

        producer, sent = Producer(kafka_config().producer_properties()), set()
        for partition in (0, 1):
            for number in range(5):
                value = "{}-{}".format(partition, number).encode()
                producer.produce(topic, key=b"p", value=value, partition=partition)
                sent.add(value)
        producer.flush()
        held = []
        deadline = time.monotonic() + 15
        while {record.partition for record in held} != {0, 1} and time.monotonic() < deadline:
            record = first.poll(topic, group)
            if record is not None:
                held.append(record)
        # The second joins while the first has records of both partitions in hand.
        moved, processed = None, set()
        while moved is None and time.monotonic() < deadline + 15:
            first_got = first.poll(topic, group)
            if first_got is not None:
                held.append(first_got)
            moved = second.poll(topic, group)
        assert moved is not None and moved.value in {record.value for record in held}  # delivered again
        # The first finishes only what it read last, and stops with the rest in hand.
        first.acknowledge(held[-1], group)
        processed.add(held[-1].value)
        first.close()
        second.acknowledge(moved, group)
        processed.add(moved.value)
        deadline = time.monotonic() + 30  # the partition the first gave up has to move too
        while processed != sent and time.monotonic() < deadline:
            record = second.poll(topic, group)
            if record is not None:
                second.acknowledge(record, group)
                processed.add(record.value)
        assert processed == sent
    finally:
        second.close()
        admin.delete_topics([topic])


def test_real_kafka_idle_wait_outlasts_max_poll_interval_on_every_topic(caplog) -> None:
    topics = ["idle-{}-{}".format(name, uuid4().hex) for name in ("a", "b")]
    with provision_topics(*topics):
        bus = _bus(**{"max.poll.interval.ms": 6000, "session.timeout.ms": 6000, "heartbeat.interval.ms": 500})
        bus._poll_timeout_seconds = 5  # ten seconds for the two, in one wait
        try:
            for _ in range(2):
                for topic in topics:
                    assert bus.poll(topic, "group-" + topic) is None
            bus.publish(topics[1], "p", b"still here")
            assert poll_required(bus, topics[1], "group-" + topics[1]).value == b"still here"
            assert "recoverable error" not in caplog.text
        finally:
            bus.close()


def test_real_kafka_a_process_started_before_its_topics_reads_them_when_they_appear(caplog) -> None:
    topics = ["later-{}-{}".format(name, uuid4().hex) for name in ("a", "b")]
    bus = _bus()
    try:
        deadline = time.monotonic() + 15
        while "recoverable error" not in caplog.text and time.monotonic() < deadline:
            for topic in topics:
                assert bus.poll(topic, "group-" + topic) is None
        assert "UNKNOWN_TOPIC_OR_PART" in caplog.text  # it has been told, and is still here
        with provision_topics(*topics):
            writer = _bus()
            for topic in topics:
                writer.publish(topic, "p", b"first")
                record = poll_required(bus, topic, "group-" + topic)
                assert record.value == b"first"
                bus.acknowledge(record, "group-" + topic)
            writer.close()
    finally:
        bus.close()


@pytest.mark.parametrize(("status", "bundle", "ends"), (
    (OutcomeStatus.FAILED, {"text": "\u20ac" * 170_000}, OutcomeStatus.FAILED),
    (OutcomeStatus.SUCCESS, {"text": "x" * 1_200_000}, OutcomeStatus.COMMITTED_PENDING),
))
def test_real_kafka_takes_how_a_run_ended_whatever_came_with_it(status, bundle, ends) -> None:
    from tests.unit.test_outcome_size import ended

    tenant = "size-{}".format(uuid4().hex[:12])
    topic, codec = TopicNames.outcomes(tenant), ContractCodec(REPOSITORY_ROOT)
    letters = "\U0001f600" * 262_144
    bus = KafkaBus(kafka_config(), poll_timeout_seconds=0.2)
    with provision_topics(topic):
        try:
            publish_outcome(bus, codec, topic, "finance", ended(
                status, bundle, {}, error=letters, outputs={"stdout": letters, "stderr": letters}))
            arrived = codec.decode_outcome(poll_required(bus, topic, "size-{}".format(uuid4().hex)).value)
            assert arrived.status is ends
        finally:
            bus.close()
