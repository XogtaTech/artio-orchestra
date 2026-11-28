from datetime import datetime, timezone
from typing import Callable, Optional
from uuid import NAMESPACE_URL, uuid5

from artio_orchestra_core import ContractCodec, DeadLetter
from artio_orchestra_kafka.bus import BusRecord, MessageBus
from artio_orchestra_kafka.topics import TopicNames


class DeadLetterPublisher:
    def __init__(
        self,
        tenant_id: str,
        bus: MessageBus,
        codec: ContractCodec,
        clock: Optional[Callable[[], datetime]] = None,
    ) -> None:
        self._tenant_id = tenant_id
        self._bus = bus
        self._codec = codec
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def quarantine(self, record: BusRecord, consumer_group: str, error: Exception) -> DeadLetter:
        identity = "{}:{}:{}:{}".format(
            record.topic, record.partition, record.offset, consumer_group
        )
        message = " ".join(str(error).split())[:512] or "terminal record failure"
        dead_letter = DeadLetter(
            dead_letter_id=str(uuid5(NAMESPACE_URL, identity)),
            tenant_id=self._tenant_id,
            source_topic=record.topic,
            source_key=record.key,
            source_partition=record.partition,
            source_offset=record.offset,
            consumer_group=consumer_group,
            failed_at=self._clock(),
            error_type=type(error).__name__,
            error_message=message,
            payload=record.value,
        )
        self._bus.publish(
            TopicNames.dead_letters(self._tenant_id),
            record.key,
            self._codec.encode(dead_letter),
        )
        self._bus.acknowledge(record, consumer_group)
        return dead_letter