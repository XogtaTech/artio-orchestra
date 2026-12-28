import logging
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Callable, Optional, Protocol

from artio_orchestra_kafka.bus import BusRecord
from artio_orchestra_kafka.outage import is_outage

LOGGER = logging.getLogger(__name__)


class ConsumerRetriesExhausted(RuntimeError):
    pass


@dataclass(frozen=True)
class ConsumerRetrySettings:
    max_attempts: int = 5
    base_backoff_seconds: float = 2.0
    max_backoff_seconds: float = 300.0

    def __post_init__(self) -> None:
        if self.max_attempts < 1:
            raise ValueError("retry max attempts must be positive")
        if self.base_backoff_seconds <= 0 or self.max_backoff_seconds <= 0:
            raise ValueError("retry backoff must be positive")
        if self.base_backoff_seconds > self.max_backoff_seconds:
            raise ValueError("retry base backoff cannot exceed maximum backoff")


@dataclass(frozen=True)
class ConsumerRetryRecord:
    consumer_group: str
    topic: str
    partition: int
    offset: int
    status: str
    attempt_count: int
    available_at: Optional[datetime]
    last_error_type: Optional[str]
    last_error: Optional[str]


class ConsumerRetryStore(Protocol):
    """Where a consumer's retry history lives. The Agent keeps it in the bus
    database (postgres_retry), the Master in its own (consumer_retries)."""

    def get(self, record: BusRecord, consumer_group: str) -> Optional[ConsumerRetryRecord]: ...

    def record_failure(
        self,
        record: BusRecord,
        consumer_group: str,
        error: Exception,
        at: datetime,
        settings: ConsumerRetrySettings,
    ) -> ConsumerRetryRecord: ...

    def complete(self, record: BusRecord, consumer_group: str, at: datetime) -> None: ...


class ConsumerRetryCoordinator:
    def __init__(
        self,
        store: ConsumerRetryStore,
        settings: ConsumerRetrySettings = ConsumerRetrySettings(),  # noqa: B008 - frozen dataclass, safe shared default
        clock: Callable[[], datetime] = lambda: datetime.now(timezone.utc),
        sleeper: Callable[[float], None] = time.sleep,
    ) -> None:
        self._store = store
        self._settings = settings
        self._clock = clock
        self._sleeper = sleeper

    def prepare(self, record: BusRecord, consumer_group: str) -> Optional[ConsumerRetryRecord]:
        retry = self._store.get(record, consumer_group)
        if retry is None or retry.status != "RETRYING" or retry.available_at is None:
            return retry
        remaining = (retry.available_at - _aware(self._clock())).total_seconds()
        if remaining > 0:
            self._sleeper(remaining)
        return retry

    def failed(
        self, record: BusRecord, consumer_group: str, error: Exception
    ) -> ConsumerRetryRecord:
        return self._store.record_failure(
            record, consumer_group, error, self._clock(), self._settings
        )

    def succeeded(self, record: BusRecord, consumer_group: str) -> None:
        self._store.complete(record, consumer_group, self._clock())

    @staticmethod
    def exhausted_error(retry: ConsumerRetryRecord) -> ConsumerRetriesExhausted:
        return ConsumerRetriesExhausted(
            "{} attempt(s) exhausted after {}: {}".format(
                retry.attempt_count,
                retry.last_error_type or "processing failure",
                retry.last_error or "no diagnostic",
            )
        )


def quarantined(retries: ConsumerRetryCoordinator, record: BusRecord, consumer_group: str) -> None:
    """The record is in the dead letters and acknowledged. If its history
    cannot be closed now, it stays as it is, which does no harm; to raise
    would have the record taken for one still to be dealt with."""
    try:
        retries.succeeded(record, consumer_group)
    except Exception as error:
        if not is_outage(error):
            raise
        LOGGER.warning("the retry history of a quarantined record stays open: %s", type(error).__name__)


def _aware(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("retry timestamp must be timezone-aware")
    return value.astimezone(timezone.utc)