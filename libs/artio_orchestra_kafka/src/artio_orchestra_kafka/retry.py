import sqlite3
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import RLock
from typing import Callable, Optional, Union

from artio_orchestra_kafka.bus import BusRecord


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


class SQLiteConsumerRetryStore:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._connection.execute("PRAGMA busy_timeout = 5000")
        self._connection.execute("PRAGMA journal_mode = WAL")
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS consumer_retries (
                    consumer_group TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    partition_id INTEGER NOT NULL,
                    offset_id INTEGER NOT NULL,
                    status TEXT NOT NULL CHECK (
                        status IN ('RETRYING', 'COMPLETED', 'EXHAUSTED')
                    ),
                    attempt_count INTEGER NOT NULL CHECK (attempt_count >= 0),
                    available_at TEXT,
                    last_error_type TEXT,
                    last_error TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (consumer_group, topic, partition_id, offset_id)
                )
                """
            )

    def get(self, record: BusRecord, consumer_group: str) -> Optional[ConsumerRetryRecord]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM consumer_retries
                WHERE consumer_group = ? AND topic = ?
                  AND partition_id = ? AND offset_id = ?
                """,
                (consumer_group, record.topic, record.partition, record.offset),
            ).fetchone()
        return self._record(row) if row is not None else None

    def record_failure(
        self,
        record: BusRecord,
        consumer_group: str,
        error: Exception,
        at: datetime,
        settings: ConsumerRetrySettings,
    ) -> ConsumerRetryRecord:
        normalized = _aware(at)
        with self._lock, self._connection:
            existing = self.get(record, consumer_group)
            attempts = (existing.attempt_count if existing is not None else 0) + 1
            exhausted = attempts >= settings.max_attempts
            delay = min(
                settings.base_backoff_seconds * (2 ** (attempts - 1)),
                settings.max_backoff_seconds,
            )
            available_at = None if exhausted else normalized + timedelta(seconds=delay)
            message = " ".join(str(error).split())[:512] or "retryable processing failure"
            self._connection.execute(
                """
                INSERT INTO consumer_retries (
                    consumer_group, topic, partition_id, offset_id, status,
                    attempt_count, available_at, last_error_type, last_error,
                    updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT (consumer_group, topic, partition_id, offset_id)
                DO UPDATE SET status = excluded.status,
                    attempt_count = excluded.attempt_count,
                    available_at = excluded.available_at,
                    last_error_type = excluded.last_error_type,
                    last_error = excluded.last_error,
                    updated_at = excluded.updated_at
                """,
                (
                    consumer_group, record.topic, record.partition, record.offset,
                    "EXHAUSTED" if exhausted else "RETRYING", attempts,
                    available_at.isoformat() if available_at is not None else None,
                    type(error).__name__, message, normalized.isoformat(),
                ),
            )
        return self.get(record, consumer_group)  # type: ignore[return-value]

    def complete(self, record: BusRecord, consumer_group: str, at: datetime) -> None:
        normalized = _aware(at)
        with self._lock, self._connection:
            self._connection.execute(
                """
                UPDATE consumer_retries
                SET status = 'COMPLETED', available_at = NULL, updated_at = ?
                WHERE consumer_group = ? AND topic = ?
                  AND partition_id = ? AND offset_id = ?
                """,
                (
                    normalized.isoformat(), consumer_group, record.topic,
                    record.partition, record.offset,
                ),
            )

    def close(self) -> None:
        self._connection.close()

    @staticmethod
    def _record(row: sqlite3.Row) -> ConsumerRetryRecord:
        return ConsumerRetryRecord(
            consumer_group=row["consumer_group"],
            topic=row["topic"],
            partition=row["partition_id"],
            offset=row["offset_id"],
            status=row["status"],
            attempt_count=row["attempt_count"],
            available_at=(
                datetime.fromisoformat(row["available_at"])
                if row["available_at"] is not None else None
            ),
            last_error_type=row["last_error_type"],
            last_error=row["last_error"],
        )


class ConsumerRetryCoordinator:
    def __init__(
        self,
        store: SQLiteConsumerRetryStore,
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


def _aware(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("retry timestamp must be timezone-aware")
    return value.astimezone(timezone.utc)