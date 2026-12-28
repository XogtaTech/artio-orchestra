import logging
from threading import Lock
from time import monotonic
from typing import Any, Callable, Dict, Optional, Set, Tuple

from artio_orchestra_kafka.bus import BusRecord
from artio_orchestra_kafka.config import KafkaClientConfig


# While an idle loop waits, how long it blocks on one topic before it looks at
# the others.
_WAIT_SLICE_SECONDS = 0.05
# How long it waits, per topic, while a record is in hand: the loop is driving a
# run, or watching for a file, and has to come round for that.
_IN_HAND_WAIT_SECONDS = 0.2

ConsumerFactory = Callable[[Dict[str, object]], Any]

_LOGGER = logging.getLogger(__name__)

# librdkafka reports more than failures through `message.error()`.
#
# `_PARTITION_EOF` says the reader reached the end of a partition, which is the
# normal state of an idle consumer. `_MAX_POLL_EXCEEDED` says this consumer
# spent longer than `max.poll.interval.ms` between two polls and was dropped
# from its group; the client rejoins by itself on the next poll.
#
# Neither leaves the consumer unusable, so neither is a reason to end the
# process. Treating them as fatal killed `artio-orchestra-outcomes` and `artio-orchestra-agent`
# repeatedly on a developer machine, and the trigger was not a slow batch: both
# died in the same second having overshot the 300s interval by 630611ms and
# 630642ms, 31ms apart. Nothing in the application takes ten minutes and
# nothing coordinates two processes that precisely — the host had suspended,
# and the eviction was reported on wake. A laptop that sleeps is not a failure
# the services should die of.
#
# `UNKNOWN_TOPIC_OR_PART` says the topic does not exist yet, or that the broker
# asked has not heard of it: a process started beside its cluster comes up before
# its topics do. The client looks for it again and joins when it appears.
RECOVERABLE_CONSUME_ERRORS = frozenset({
    "_PARTITION_EOF", "_MAX_POLL_EXCEEDED", "UNKNOWN_TOPIC_OR_PART",
})


class TopicNotAvailable(RuntimeError):
    """A message was not published because its topic does not exist (yet)."""


class MessageTooLarge(RuntimeError):
    """A message is larger than Kafka takes, and will be however often it is
    published."""


class KafkaBus:
    """Confluent Kafka transport with explicit at-least-once acknowledgement."""

    def __init__(
        self,
        config: KafkaClientConfig,
        producer: Optional[Any] = None,
        consumer_factory: Optional[ConsumerFactory] = None,
        poll_timeout_seconds: float = 1.0,
    ) -> None:
        default_producer = None
        default_consumer_factory = None
        if producer is None or consumer_factory is None:
            default_producer, default_consumer_factory = self._default_clients(config)
        self._config = config
        self._producer = producer or default_producer
        self._consumer_factory = consumer_factory or default_consumer_factory
        self._poll_timeout_seconds = poll_timeout_seconds
        self._consumers: Dict[Tuple[str, str], Any] = {}
        self._inflight: Dict[Tuple[str, str, int, int], Any] = {}
        # Each partition's records since the last commit, by offset, in order:
        # None while in hand, the message once acknowledged.
        self._uncommitted: Dict[Tuple[str, str, int], Dict[int, Any]] = {}
        # What was polled and found empty since anything last happened here,
        # and messages that arrived for one topic while another was polled.
        self._quiet: Set[Tuple[str, str]] = set()
        self._arrived: Dict[Tuple[str, str], Any] = {}
        self._lock = Lock()

    @classmethod
    def from_config(cls, config: KafkaClientConfig, poll_timeout_seconds: float = 1.0) -> "KafkaBus":
        return cls(config=config, poll_timeout_seconds=poll_timeout_seconds)

    def publish(self, topic: str, key: str, value: bytes) -> BusRecord:
        if not topic or not key or not isinstance(value, bytes):
            raise ValueError("topic, key, and byte payload are required")
        delivered: Dict[str, Any] = {}

        def on_delivery(error: Any, message: Any) -> None:
            delivered["error"] = error
            delivered["message"] = message

        try:
            self._producer.produce(
                topic=topic,
                key=key.encode("utf-8"),
                value=value,
                on_delivery=on_delivery,
            )
        except Exception as error:
            if self._is_unknown_topic(error.args[0] if error.args else None):
                raise TopicNotAvailable("Kafka delivery failed: {}".format(error)) from error
            if self._is_too_large(error.args[0] if error.args else None):
                raise MessageTooLarge("Kafka delivery failed: {}".format(error)) from error
            raise
        remaining = self._producer.flush()
        if remaining:
            raise TimeoutError("{} Kafka message(s) were not delivered".format(remaining))
        if delivered.get("error") is not None:
            error = delivered["error"]
            failure = (
                TopicNotAvailable if self._is_unknown_topic(error)
                else MessageTooLarge if self._is_too_large(error)
                else RuntimeError
            )
            raise failure("Kafka delivery failed: {}".format(error))
        message = delivered.get("message")
        if message is None:
            raise RuntimeError("Kafka producer did not return delivery metadata")
        self._quiet.clear()
        return self._record(message)

    def poll(self, topic: str, consumer_group: str) -> Optional[BusRecord]:
        """The topic's next record, or None.

        A loop may poll several topics in turn, and one of them being empty
        does not hold it up. It waits once a whole round found nothing: when a
        topic already found empty comes up again with no record read, published
        or acknowledged in between. Then it waits on all of those topics, for
        one poll timeout each, and returns as soon as any has a message.
        """
        polled = (topic, consumer_group)
        consumer = self._consumer(topic, consumer_group)
        message = self._arrived.pop(polled, None)
        if message is None:  # a message with an empty value is false
            message = consumer.poll(0)
        if message is None and polled in self._quiet:
            message = self._wait(polled, consumer)
            self._quiet.clear()
        if message is None:
            self._quiet.add(polled)
            return None
        error = message.error()
        if error is not None:
            if self._is_recoverable(error):
                # Same answer as an empty poll: the caller loops and tries
                # again, which is exactly what lets the client rejoin.
                _LOGGER.warning(
                    "Kafka poll on %s/%s continuing after a recoverable error: %s",
                    topic,
                    consumer_group,
                    error,
                )
                return None
            raise RuntimeError("Kafka consume failed: {}".format(error))
        self._quiet.clear()
        record = self._record(message)
        with self._lock:
            self._inflight[(topic, consumer_group, record.partition, record.offset)] = message
            uncommitted = self._uncommitted.setdefault((topic, consumer_group, record.partition), {})
            if uncommitted and record.offset <= max(uncommitted):
                # The partition went to another consumer and came back: it
                # starts again from the commit, and so does this account of it.
                uncommitted.clear()
            uncommitted[record.offset] = None
        return record

    def hold(self, topic: str, consumer_group: str) -> None:
        """Stay in the group and take nothing: for a process that will still
        acknowledge what it has in hand. A consumer that is not polled for
        ``max.poll.interval.ms`` loses its partitions, and its commits fail."""
        consumer = self._consumers.get((topic, consumer_group))
        if consumer is None:
            return
        consumer.pause(consumer.assignment())
        message = consumer.poll(0)
        if message is not None and message.error() is None:
            # From a partition given to this process just now. No commit made
            # here passes it, so whoever has the partition next gets it.
            consumer.pause(consumer.assignment())

    def _wait(self, polled: Tuple[str, str], consumer: Any) -> Optional[Any]:
        each = self._poll_timeout_seconds
        if self._inflight:
            each = min(each, _IN_HAND_WAIT_SECONDS)
        seconds = each * len(self._quiet)
        others = [key for key in self._quiet if key != polled]
        if not others:
            return consumer.poll(seconds)
        # Every consumer is polled throughout, so none overruns its
        # max.poll.interval.ms and each takes its part in a rebalance.
        deadline = monotonic() + seconds
        while (remaining := deadline - monotonic()) > 0:
            message = consumer.poll(min(_WAIT_SLICE_SECONDS, remaining))
            if message is not None:
                return message
            for key in others:
                message = self._consumer(*key).poll(0)
                if message is not None:
                    self._arrived[key] = message
                    return None
        return None

    def acknowledge(self, record: BusRecord, consumer_group: str) -> None:
        """Commit the partition up to the first record still in hand.

        A Kafka commit covers every record before it, so committing one that
        finished first would drop an earlier one still running, or waiting for
        its file, if this process stopped. A record read and acknowledged on
        its own is committed at once.
        """
        identity = (record.topic, consumer_group, record.partition, record.offset)
        with self._lock:
            try:
                message = self._inflight.pop(identity)
            except KeyError as error:
                raise ValueError("record is not awaiting acknowledgement") from error
            uncommitted = self._uncommitted.get((record.topic, consumer_group, record.partition), {})
            if record.offset in uncommitted:
                uncommitted[record.offset] = message
            message = None
            for offset, done in list(uncommitted.items()):
                if done is None:
                    break
                message = uncommitted.pop(offset)
        self._quiet.clear()
        if message is not None:
            consumer = self._consumer(record.topic, consumer_group)
            consumer.commit(message=message, asynchronous=False)

    def close(self) -> None:
        with self._lock:
            consumers = list(self._consumers.values())
            self._consumers.clear()
            self._inflight.clear()
            self._arrived.clear()
            self._uncommitted.clear()
        for consumer in consumers:
            consumer.close()

    def _consumer(self, topic: str, consumer_group: str) -> Any:
        identity = (topic, consumer_group)
        with self._lock:
            consumer = self._consumers.get(identity)
            if consumer is None:
                consumer = self._consumer_factory(
                    self._config.consumer_properties(consumer_group)
                )
                consumer.subscribe([topic])
                self._consumers[identity] = consumer
            return consumer

    @staticmethod
    def _is_unknown_topic(error: Any) -> bool:
        name = getattr(error, "name", None)
        return callable(name) and name() in ("UNKNOWN_TOPIC_OR_PART", "_UNKNOWN_TOPIC")

    @staticmethod
    def _is_too_large(error: Any) -> bool:
        name = getattr(error, "name", None)
        return callable(name) and name() == "MSG_SIZE_TOO_LARGE"

    @staticmethod
    def _is_recoverable(error: Any) -> bool:
        """Whether polling again is the right response to `error`.

        Read through `getattr` rather than importing `confluent_kafka`: this
        module works against any object with librdkafka's message shape, and
        the import is deliberately deferred to `_default_clients`.
        """
        name = getattr(error, "name", None)
        if callable(name) and name() in RECOVERABLE_CONSUME_ERRORS:
            return True
        retriable = getattr(error, "retriable", None)
        return bool(callable(retriable) and retriable())

    @staticmethod
    def _record(message: Any) -> BusRecord:
        key = message.key()
        return BusRecord(
            topic=message.topic(),
            key=key.decode("utf-8") if isinstance(key, bytes) else str(key),
            value=message.value(),
            offset=message.offset(),
            partition=message.partition(),
        )

    @staticmethod
    def _default_clients(config: KafkaClientConfig) -> Tuple[Any, ConsumerFactory]:
        try:
            from confluent_kafka import Consumer, Producer
        except ImportError as error:
            raise RuntimeError(
                "production Kafka support requires: pip install 'artio-orchestra[kafka]'"
            ) from error
        return Producer(config.producer_properties()), Consumer
