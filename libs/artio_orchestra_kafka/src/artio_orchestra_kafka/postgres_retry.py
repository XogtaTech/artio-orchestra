"""PostgreSQL consumer-retry history shared by all replicas of an agent.

It lives in the shared bus database so a pod reschedule does not wipe retry
budgets: attempts, backoff availability, and exhaustion state follow the
record identity, not the replica.
"""

from datetime import datetime, timedelta, timezone
from threading import RLock
from typing import Optional


from artio_orchestra_kafka.bus import BusRecord
from artio_orchestra_kafka.outage import connect as network_connect
from artio_orchestra_kafka.postgres_schema import (
    AGENT_CONSUMER_RETRIES_SCHEMA,
    ensure_journal_index,
    ensure_relations,
)
from artio_orchestra_kafka.retry import ConsumerRetryRecord

_RELATIONS = ("agent_consumer_retries",)


class PostgresConsumerRetryStore:
    def __init__(self, dsn: str, connect=None) -> None:
        if not dsn.strip():
            raise ValueError("PostgreSQL DSN is required")
        self._dsn = dsn
        self._connect = connect or network_connect
        self._lock = RLock()
        if connect is not None:
            # Test seam: a psycopg-compatible connection factory.
            self._connection = None
            self._ensure_schema()
        else:
            self._connection = self._open()
            self._ensure_schema()

    def _open(self):
        return self._connect(self._dsn, autocommit=True)

    def _connection_or_reconnect(self):
        if self._connection is None or self._connection.closed:
            self._connection = self._open()
        return self._connection

    def _ensure_schema(self) -> None:
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            ensure_relations(cursor, _RELATIONS, (AGENT_CONSUMER_RETRIES_SCHEMA,))
            ensure_journal_index(cursor, "idx_agent_consumer_retries_completed_at")

    def get(self, record: BusRecord, consumer_group: str) -> Optional[ConsumerRetryRecord]:
        with self._lock:
            connection = self._connection_or_reconnect()
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    SELECT consumer_group, topic, partition_id, offset_id,
                           status, attempt_count, available_at,
                           last_error_type, last_error
                    FROM agent_consumer_retries
                    WHERE consumer_group = %s AND topic = %s
                      AND partition_id = %s AND offset_id = %s
                    """,
                    (consumer_group, record.topic, record.partition, record.offset),
                )
                row = cursor.fetchone()
        return self._record(row) if row is not None else None

    def record_failure(
        self,
        record: BusRecord,
        consumer_group: str,
        error: Exception,
        at: datetime,
        settings,
    ) -> ConsumerRetryRecord:
        if at.tzinfo is None:
            raise ValueError("retry timestamps must be timezone-aware")
        normalized = at
        existing = self.get(record, consumer_group)
        attempts = (existing.attempt_count if existing is not None else 0) + 1
        exhausted = attempts >= settings.max_attempts
        delay = min(
            settings.base_backoff_seconds * (2 ** (attempts - 1)),
            settings.max_backoff_seconds,
        )
        available_at = None if exhausted else normalized + timedelta(seconds=delay)
        message = " ".join(str(error).split())[:512] or "retryable processing failure"
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        INSERT INTO agent_consumer_retries (
                            consumer_group, topic, partition_id, offset_id,
                            status, attempt_count, available_at,
                            last_error_type, last_error, updated_at
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                        ON CONFLICT (consumer_group, topic, partition_id, offset_id)
                        DO UPDATE SET status = EXCLUDED.status,
                            attempt_count = EXCLUDED.attempt_count,
                            available_at = EXCLUDED.available_at,
                            last_error_type = EXCLUDED.last_error_type,
                            last_error = EXCLUDED.last_error,
                            updated_at = EXCLUDED.updated_at
                        """,
                        (
                            consumer_group, record.topic, record.partition,
                            record.offset,
                            "EXHAUSTED" if exhausted else "RETRYING", attempts,
                            available_at, type(error).__name__, message,
                            normalized,
                        ),
                    )
            except Exception:
                if not connection.closed:
                    connection.rollback()
                raise
        return self.get(record, consumer_group)

    def complete(self, record: BusRecord, consumer_group: str, at: datetime) -> None:
        if at.tzinfo is None:
            raise ValueError("retry timestamps must be timezone-aware")
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        UPDATE agent_consumer_retries
                        SET status = 'COMPLETED', available_at = NULL,
                            updated_at = %s
                        WHERE consumer_group = %s AND topic = %s
                          AND partition_id = %s AND offset_id = %s
                        """,
                        (
                            at.astimezone(timezone.utc), consumer_group,
                            record.topic, record.partition, record.offset,
                        ),
                    )
            except Exception:
                if not connection.closed:
                    connection.rollback()
                raise

    def purge_completed(self, before: datetime, limit: int = 1000) -> int:
        """Remove the history of records acknowledged long ago.

        RETRYING and EXHAUSTED rows stay whatever their age: their record is
        not acknowledged, and without its row a poison message would start its
        attempts again when it is redelivered.
        """
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        DELETE FROM agent_consumer_retries
                        WHERE ctid = ANY (ARRAY(
                            SELECT ctid FROM agent_consumer_retries
                            WHERE status = 'COMPLETED' AND updated_at < %s
                            ORDER BY updated_at ASC
                            LIMIT %s
                            FOR UPDATE SKIP LOCKED
                        ))
                        """,
                        (before.astimezone(timezone.utc), limit),
                    )
                    return cursor.rowcount
            except Exception:
                if not connection.closed:
                    connection.rollback()
                raise

    def close(self) -> None:
        if self._connection is not None and not self._connection.closed:
            self._connection.close()

    @staticmethod
    def _record(row) -> ConsumerRetryRecord:
        return ConsumerRetryRecord(
            consumer_group=row[0],
            topic=row[1],
            partition=row[2],
            offset=row[3],
            status=row[4],
            attempt_count=row[5],
            available_at=row[6],
            last_error_type=row[7],
            last_error=row[8],
        )
