from datetime import datetime, timedelta, timezone
from threading import RLock
from typing import Optional

from artio_orchestra_kafka import BusRecord, ConsumerRetryRecord, ConsumerRetrySettings
from artio_orchestra_master.postgres import PostgresConnection, PostgresRow
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


class PostgresConsumerRetryStore:
    """The Master consumers' retry history, kept per record identity (group,
    topic, partition, offset) so a restart resumes a record's backoff and
    attempt budget instead of starting it over."""

    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "consumer-retries")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def get(self, record: BusRecord, consumer_group: str) -> Optional[ConsumerRetryRecord]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM consumer_retries
                WHERE consumer_group = %s AND topic = %s
                  AND partition_id = %s AND offset_id = %s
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
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
                SET status = 'COMPLETED', available_at = NULL, updated_at = %s
                WHERE consumer_group = %s AND topic = %s
                  AND partition_id = %s AND offset_id = %s
                """,
                (
                    normalized.isoformat(), consumer_group, record.topic,
                    record.partition, record.offset,
                ),
            )

    def purge_completed(self, before: datetime, limit: int = 1000) -> int:
        """Remove the history of records acknowledged long ago. RETRYING and
        EXHAUSTED rows stay whatever their age: their record is not
        acknowledged, and a redelivery must not start its attempts again."""
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            return self._connection.execute(
                """
                DELETE FROM consumer_retries
                WHERE ctid = ANY (ARRAY(
                    SELECT ctid FROM consumer_retries
                    WHERE status = 'COMPLETED' AND updated_at < %s
                    ORDER BY updated_at ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                ))
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            ).rowcount

    def close(self) -> None:
        self._connection.close()

    @staticmethod
    def _record(row: PostgresRow) -> ConsumerRetryRecord:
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


def _aware(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("retry timestamp must be timezone-aware")
    return value.astimezone(timezone.utc)
