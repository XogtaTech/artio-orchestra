import time
from typing import Optional

import pytest

from artio_orchestra_kafka import KafkaBus, KafkaClientConfig


class FakeMessage:
    def __init__(
        self,
        topic: str,
        key: bytes,
        value: bytes,
        offset: int = 4,
        partition: int = 2,
        error: Optional[str] = None,
    ) -> None:
        self._topic = topic
        self._key = key
        self._value = value
        self._offset = offset
        self._partition = partition
        self._error = error

    def topic(self):
        return self._topic

    def key(self):
        return self._key

    def value(self):
        return self._value

    def offset(self):
        return self._offset

    def partition(self):
        return self._partition

    def error(self):
        return self._error


class FakeProducer:
    def __init__(self) -> None:
        self.produced = []

    def produce(self, topic, key, value, on_delivery):
        message = FakeMessage(topic, key, value)
        self.produced.append(message)
        on_delivery(None, message)

    def flush(self):
        return 0


class FakeConsumer:
    def __init__(self, properties, message) -> None:
        self.properties = properties
        self.message = message
        self.subscriptions = []
        self.commits = []
        self.closed = False

    def subscribe(self, topics):
        self.subscriptions.append(topics)

    def poll(self, timeout):
        message, self.message = self.message, None
        return message

    def commit(self, message, asynchronous):
        self.commits.append((message, asynchronous))

    def close(self):
        self.closed = True


def kafka_config() -> KafkaClientConfig:
    return KafkaClientConfig(
        bootstrap_servers="kafka.artio-orchestra.internal:9094",
        sasl_username="finance-agent",
        sasl_password="secret-from-mounted-file",
        ssl_ca_location="/var/run/artio-orchestra/ca.crt",
        ssl_certificate_location="/var/run/artio-orchestra/tls.crt",
        ssl_key_location="/var/run/artio-orchestra/tls.key",
        client_id="finance-agent-a",
    )


def test_secure_properties_require_mtls_sasl_and_manual_commits() -> None:
    config = kafka_config()

    producer = config.producer_properties()
    consumer = config.consumer_properties("finance-agent")

    assert producer["security.protocol"] == "SASL_SSL"
    assert producer["sasl.mechanism"] == "SCRAM-SHA-512"
    assert producer["ssl.certificate.location"] == "/var/run/artio-orchestra/tls.crt"
    assert producer["enable.idempotence"] is True
    assert producer["acks"] == "all"
    assert consumer["enable.auto.commit"] is False
    assert consumer["isolation.level"] == "read_committed"


def test_plaintext_profile_omits_sasl_and_tls_properties() -> None:
    config = KafkaClientConfig(
        bootstrap_servers="127.0.0.1:9092",
        client_id="integration-test",
        security_protocol="PLAINTEXT",
    )

    properties = config.producer_properties()

    assert properties["security.protocol"] == "PLAINTEXT"
    assert "sasl.username" not in properties
    assert "ssl.ca.location" not in properties


def test_kafka_bus_publishes_polls_and_commits_exact_record() -> None:
    topic = "artio-orchestra.xogta.finance.work.dispatch"
    native_message = FakeMessage(topic, b"finance", b"work")
    producer = FakeProducer()
    consumers = []

    def consumer_factory(properties):
        consumer = FakeConsumer(properties, native_message)
        consumers.append(consumer)
        return consumer

    bus = KafkaBus(kafka_config(), producer, consumer_factory, poll_timeout_seconds=0.01)

    published = bus.publish(topic, "finance", b"work")
    received = bus.poll(topic, "finance-agent")

    assert published.partition == 2
    assert received == published
    assert consumers[0].subscriptions == [[topic]]
    assert consumers[0].properties["group.id"] == "finance-agent"
    assert consumers[0].commits == []

    bus.acknowledge(received, "finance-agent")
    assert consumers[0].commits == [(native_message, False)]

    bus.close()
    assert consumers[0].closed is True


def test_kafka_bus_rejects_acknowledgement_for_unknown_delivery() -> None:
    producer = FakeProducer()
    bus = KafkaBus(kafka_config(), producer, lambda properties: FakeConsumer(properties, None))
    record = bus.publish("artio-orchestra.xogta.outcomes", "finance", b"result")

    with pytest.raises(ValueError, match="not awaiting"):
        bus.acknowledge(record, "master")


def test_configuration_rejects_insecure_or_incomplete_values() -> None:
    with pytest.raises(ValueError, match="ssl_ca_location"):
        KafkaClientConfig(
            bootstrap_servers="kafka:9094",
            sasl_username="agent",
            sasl_password="secret",
            ssl_ca_location="",
            ssl_certificate_location="tls.crt",
            ssl_key_location="tls.key",
        )


class FakeError:
    """A librdkafka error as `message.error()` returns it."""

    def __init__(self, name: str, retriable: bool = False, fatal: bool = False) -> None:
        self._name = name
        self._retriable = retriable
        self._fatal = fatal

    def name(self):
        return self._name

    def retriable(self):
        return self._retriable

    def fatal(self):
        return self._fatal

    def __str__(self):
        return "KafkaError{{code={}}}".format(self._name)


class SequenceConsumer(FakeConsumer):
    """Returns a scripted series of poll results instead of a single message."""

    def __init__(self, properties, messages) -> None:
        super().__init__(properties, None)
        self.messages = list(messages)
        self.polls = 0

    def poll(self, timeout):
        self.polls += 1
        return self.messages.pop(0) if self.messages else None


def bus_over(messages):
    consumers = []

    def consumer_factory(properties):
        consumer = SequenceConsumer(properties, messages)
        consumers.append(consumer)
        return consumer

    bus = KafkaBus(
        kafka_config(), FakeProducer(), consumer_factory, poll_timeout_seconds=0.01
    )
    return bus, consumers


def test_an_evicted_consumer_keeps_polling_and_still_receives_the_next_record() -> None:
    """The crash loop this prevents.

    Any gap longer than `max.poll.interval.ms` between two polls gets the
    consumer dropped from its group — on a developer machine, usually because
    the host suspended — and librdkafka reports the eviction as an error on the
    next poll. Ending the process there is what took `artio-orchestra-outcomes` down; the
    consumer is fine and rejoins on the poll after it.
    """
    topic = "artio-orchestra.xogta.outcomes"
    delivered = FakeMessage(topic, b"finance", b"result")
    bus, consumers = bus_over([
        FakeMessage(topic, b"", b"", error=FakeError("_MAX_POLL_EXCEEDED")),
        delivered,
    ])

    assert bus.poll(topic, "master") is None

    received = bus.poll(topic, "master")
    assert received is not None
    assert received.value == b"result"
    assert consumers[0].polls == 2

    bus.acknowledge(received, "master")
    assert consumers[0].commits == [(delivered, False)]


def test_reaching_the_end_of_a_partition_is_not_a_failure() -> None:
    topic = "artio-orchestra.xogta.outcomes"
    bus, _ = bus_over([FakeMessage(topic, b"", b"", error=FakeError("_PARTITION_EOF"))])

    assert bus.poll(topic, "master") is None


def test_a_retriable_error_is_polled_through() -> None:
    topic = "artio-orchestra.xogta.outcomes"
    bus, _ = bus_over([
        FakeMessage(topic, b"", b"", error=FakeError("_TRANSPORT", retriable=True)),
    ])

    assert bus.poll(topic, "master") is None


def test_an_unrecoverable_consume_error_still_ends_the_run() -> None:
    """Only the errors named recoverable are swallowed.

    A consumer that cannot authenticate will never succeed by polling again,
    and hiding that behind a warning would trade one silent failure for
    another.
    """
    topic = "artio-orchestra.xogta.outcomes"
    bus, _ = bus_over([
        FakeMessage(topic, b"", b"", error=FakeError("_AUTHENTICATION", fatal=True)),
    ])

    with pytest.raises(RuntimeError, match="Kafka consume failed"):
        bus.poll(topic, "master")


class LoopConsumer(FakeConsumer):
    """A topic's messages, and how long each poll was allowed to block."""

    def __init__(self, properties) -> None:
        super().__init__(properties, None)
        self.messages, self.timeouts = [], []

    def poll(self, timeout):
        self.timeouts.append(timeout)
        if self.messages:
            return self.messages.pop(0)
        time.sleep(timeout)
        return None


def two_topics(poll_timeout_seconds):
    """A loop's bus on a topic with the work and a quiet one."""
    consumers = {}

    def consumer_factory(properties):
        consumers[properties["group.id"]] = consumer = LoopConsumer(properties)
        return consumer

    bus = KafkaBus(kafka_config(), FakeProducer(), consumer_factory, poll_timeout_seconds=poll_timeout_seconds)
    bus._consumer("work", "work"), bus._consumer("quiet", "quiet")
    return bus, consumers["work"], consumers["quiet"]


def test_a_quiet_topic_does_not_hold_up_a_busy_one() -> None:
    bus, work, quiet = two_topics(poll_timeout_seconds=1.0)
    work.messages = [FakeMessage("work", b"p", b"", offset=n) for n in range(20)]
    for _ in range(20):
        bus.acknowledge(bus.poll("work", "work"), "work")
        assert bus.poll("quiet", "quiet") is None
    assert set(work.timeouts + quiet.timeouts) == {0}


def test_an_idle_loop_waits_on_all_its_topics_together() -> None:
    bus, work, quiet = two_topics(poll_timeout_seconds=0.2)
    started, rounds = time.monotonic(), 4
    for _ in range(rounds):
        assert bus.poll("work", "work") is None
        assert bus.poll("quiet", "quiet") is None
    # The first round only finds out; each after it takes one timeout a topic.
    assert time.monotonic() - started == pytest.approx(0.4 * (rounds - 1), abs=0.3)
    # A message on the other topic ends the wait, and is delivered in its turn.
    quiet.messages = [None, None, FakeMessage("quiet", b"p", b"", offset=0)]
    bus._poll_timeout_seconds = 30
    started = time.monotonic()
    assert bus.poll("work", "work") is None
    assert bus.poll("quiet", "quiet").offset == 0
    assert time.monotonic() - started < 5


def test_a_loop_with_a_record_in_hand_comes_round_sooner() -> None:
    bus, work, _ = two_topics(poll_timeout_seconds=30)
    work.messages = [FakeMessage("work", b"p", b"dispatch")]
    assert bus.poll("work", "work") is not None  # its job is running
    started = time.monotonic()
    for _ in range(3):
        assert bus.poll("quiet", "quiet") is None
        assert bus.poll("work", "work") is None
    assert time.monotonic() - started < 5


def test_a_partition_is_committed_up_to_the_first_record_in_hand() -> None:
    messages = [FakeMessage("work", b"p", b"", offset=n) for n in range(4)]
    bus, consumers = bus_over(messages[:])
    records = [bus.poll("work", "agent") for _ in range(4)]
    commits = consumers[0].commits
    for index, committed in ((2, []), (0, [0]), (3, [0]), (1, [0, 3])):
        bus.acknowledge(records[index], "agent")
        assert [message.offset() for message, _ in commits] == committed


def test_a_partition_that_comes_back_starts_its_account_again() -> None:
    def message(offset):
        return FakeMessage("work", b"p", b"", offset=offset)

    # 4 and 5 are in hand when the partition goes; it comes back at 4.
    bus, consumers = bus_over([message(4), message(5), message(4)])
    four, five, again = (bus.poll("work", "agent") for _ in range(3))
    bus.acknowledge(five, "agent")  # will be delivered again, after 4
    assert consumers[0].commits == []
    bus.acknowledge(again, "agent")
    assert [message.offset() for message, _ in consumers[0].commits] == [4]


@pytest.mark.parametrize("raised", (True, False))
def test_publishing_to_a_topic_that_does_not_exist_is_told_apart(raised) -> None:
    from artio_orchestra_kafka.kafka_bus import TopicNotAvailable

    class Producer(FakeProducer):
        def produce(self, topic, key, value, on_delivery):
            if raised:  # librdkafka remembers that the topic was not there
                raise RuntimeError(FakeError("_UNKNOWN_TOPIC"))
            on_delivery(FakeError(self.answer), None)

    producer = Producer()
    bus = KafkaBus(kafka_config(), producer, lambda properties: FakeConsumer(properties, None))
    producer.answer = "UNKNOWN_TOPIC_OR_PART"
    with pytest.raises(TopicNotAvailable):
        bus.publish("heartbeats", "p", b"")
    if not raised:
        producer.answer = "_MSG_TIMED_OUT"  # the broker is unreachable
        with pytest.raises(RuntimeError) as failure:
            bus.publish("heartbeats", "p", b"")
        assert not isinstance(failure.value, TopicNotAvailable)


class PausableConsumer(SequenceConsumer):
    """Takes and gives as told; what a new partition brings comes even so."""

    def __init__(self, properties, messages) -> None:
        super().__init__(properties, messages)
        self.paused, self.refuse = None, []

    def assignment(self):
        return ["work-0"]

    def pause(self, partitions):
        self.paused = True

    def resume(self, partitions):
        self.paused = False

    def commit(self, message, asynchronous):
        if self.refuse:
            raise RuntimeError(FakeError(self.refuse.pop(0)))
        super().commit(message, asynchronous)


def pausable(offsets):
    consumers = []
    messages = [FakeMessage("work", b"p", b"", offset=offset) for offset in offsets]
    bus = KafkaBus(kafka_config(), FakeProducer(), lambda properties: consumers.append(
        PausableConsumer(properties, messages)) or consumers[-1])
    return bus, consumers


def test_a_process_that_takes_nothing_stays_in_its_group_and_loses_nothing() -> None:
    bus, consumers = pausable([4, 5, 6])
    bus.hold("work", "agent")  # before the first poll there is no group to stay in
    assert consumers == []
    four = bus.poll("work", "agent")

    bus.hold("work", "agent")  # these two are from partitions it was given just now
    bus.hold("work", "agent")
    assert consumers[0].paused and consumers[0].polls == 3
    bus.acknowledge(four, "agent")
    assert [message.offset() for message, _ in consumers[0].commits] == [4]

    bus.go_on("work", "agent")
    assert not consumers[0].paused
    assert [bus.poll("work", "agent").offset for _ in range(2)] == [5, 6]


def test_a_commit_that_failed_is_made_again() -> None:
    from artio_orchestra_kafka.outage import BrokerUnavailable

    bus, consumers = pausable([4, 5])
    four, five = bus.poll("work", "agent"), bus.poll("work", "agent")
    consumers[0].refuse = ["_TIMED_OUT"]
    bus.acknowledge(five, "agent")  # held back by the one before: nothing is committed
    with pytest.raises(BrokerUnavailable):
        bus.acknowledge(four, "agent")
    assert consumers[0].commits == []

    bus.acknowledge(four, "agent")

    assert [message.offset() for message, _ in consumers[0].commits] == [5]
    with pytest.raises(ValueError, match="not awaiting"):
        bus.acknowledge(four, "agent")


def test_a_record_whose_partition_has_gone_to_another_is_done_with() -> None:
    bus, consumers = pausable([4])
    four = bus.poll("work", "agent")
    consumers[0].refuse = ["ILLEGAL_GENERATION"]

    bus.acknowledge(four, "agent")

    assert consumers[0].commits == []


@pytest.mark.parametrize(("name", "retriable", "unavailable"), (
    ("_MSG_TIMED_OUT", False, True), ("_TRANSPORT", False, True), ("NOT_ENOUGH_REPLICAS", True, True),
    ("TOPIC_AUTHORIZATION_FAILED", False, False), ("_FATAL", False, False),
))
@pytest.mark.parametrize("raised", (True, False))
def test_a_broker_that_does_not_answer_is_told_from_one_that_refuses(raised, name, retriable, unavailable) -> None:
    from artio_orchestra_kafka.outage import is_outage

    class Producer(FakeProducer):
        def produce(self, topic, key, value, on_delivery):
            if raised:
                raise RuntimeError(FakeError(name, retriable))
            on_delivery(FakeError(name, retriable), None)

    bus = KafkaBus(kafka_config(), Producer(), lambda properties: FakeConsumer(properties, None))
    with pytest.raises(RuntimeError) as failure:
        bus.publish("outcomes", "p", b"")
    assert is_outage(failure.value) is unavailable


@pytest.mark.parametrize("raised", (True, False))
def test_a_message_kafka_will_never_take_is_told_apart(raised) -> None:
    from artio_orchestra_kafka.kafka_bus import MessageTooLarge

    class Producer(FakeProducer):
        def produce(self, topic, key, value, on_delivery):
            if raised:  # over the client's own limit; the broker's comes back as a delivery error
                raise RuntimeError(FakeError("MSG_SIZE_TOO_LARGE"))
            on_delivery(FakeError("MSG_SIZE_TOO_LARGE"), None)

    bus = KafkaBus(kafka_config(), Producer(), lambda properties: FakeConsumer(properties, None))
    with pytest.raises(MessageTooLarge):
        bus.publish("outcomes", "p", b"")
