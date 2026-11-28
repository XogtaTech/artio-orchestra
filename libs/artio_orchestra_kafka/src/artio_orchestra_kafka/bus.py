from dataclasses import dataclass
from threading import Lock
from typing import Dict, List, Optional, Protocol, Tuple


@dataclass(frozen=True)
class BusRecord:
    topic: str
    key: str
    value: bytes
    offset: int
    partition: int = 0


class MessageBus(Protocol):
    def publish(self, topic: str, key: str, value: bytes) -> BusRecord:
        ...

    def poll(self, topic: str, consumer_group: str) -> Optional[BusRecord]:
        ...

    def acknowledge(self, record: BusRecord, consumer_group: str) -> None:
        ...


class InMemoryBus:
    """Kafka-shaped deterministic transport for tests and local development."""

    def __init__(self) -> None:
        self._records: Dict[str, List[BusRecord]] = {}
        self._committed_offsets: Dict[Tuple[str, str], int] = {}
        self._lock = Lock()

    def publish(self, topic: str, key: str, value: bytes) -> BusRecord:
        if not topic or not key or not isinstance(value, bytes):
            raise ValueError("topic, key, and byte payload are required")
        with self._lock:
            records = self._records.setdefault(topic, [])
            record = BusRecord(topic=topic, key=key, value=value, offset=len(records))
            records.append(record)
            return record

    def poll(self, topic: str, consumer_group: str) -> Optional[BusRecord]:
        if not topic or not consumer_group:
            raise ValueError("topic and consumer_group are required")
        with self._lock:
            next_offset = self._committed_offsets.get((topic, consumer_group), -1) + 1
            records = self._records.get(topic, [])
            return records[next_offset] if next_offset < len(records) else None

    def acknowledge(self, record: BusRecord, consumer_group: str) -> None:
        with self._lock:
            cursor = (record.topic, consumer_group)
            expected_offset = self._committed_offsets.get(cursor, -1) + 1
            if record.offset != expected_offset:
                raise ValueError(
                    "cannot acknowledge offset {}; expected {}".format(record.offset, expected_offset)
                )
            self._committed_offsets[cursor] = record.offset
