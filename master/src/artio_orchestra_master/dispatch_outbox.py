import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import RLock
from typing import Optional, Union

from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns


@dataclass(frozen=True)
class DispatchRecord:
    dispatch_id: str
    project_id: str
    topic: str
    key: str
    value: bytes
    created_at: datetime
    status: str = "PENDING"
    attempt_count: int = 0
    available_at: Optional[datetime] = None
    claimed_at: Optional[datetime] = None
    sent_at: Optional[datetime] = None
    last_error: Optional[str] = None


class SQLiteDispatchOutbox:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS dispatch_outbox (
                    dispatch_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    topic TEXT NOT NULL,
                    message_key TEXT NOT NULL,
                    message_value BLOB NOT NULL,
                    created_at TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('PENDING', 'CLAIMED', 'SENT')),
                    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
                    available_at TEXT,
                    claimed_at TEXT,
                    sent_at TEXT,
                    last_error TEXT
                )
                """
            )
        migrate_sqlite(
            self._connection,
            "dispatch-outbox",
            (SQLiteMigration(1, require_columns({
                "dispatch_outbox": (
                    "dispatch_id", "project_id", "topic", "message_key",
                    "message_value", "created_at", "status", "attempt_count",
                ),
            })),),
        )
        with self._connection:
            self._connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_dispatch_outbox_sent_at
                ON dispatch_outbox (sent_at)
                WHERE status = 'SENT'
                """
            )

    def enqueue(self, record: DispatchRecord) -> DispatchRecord:
        if record.created_at.tzinfo is None:
            raise ValueError("dispatch timestamp must be timezone-aware")
        if not record.dispatch_id or not record.project_id or not record.topic or not record.key:
            raise ValueError("dispatch identity, project, topic, and key are required")
        if not isinstance(record.value, bytes):
            raise ValueError("dispatch value must be bytes")
        if (
            record.status != "PENDING"
            or record.attempt_count != 0
            or record.available_at is not None
            or record.claimed_at is not None
            or record.sent_at is not None
            or record.last_error is not None
        ):
            raise ValueError("new dispatch must have pending delivery state")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT OR IGNORE INTO dispatch_outbox (
                    dispatch_id, project_id, topic, message_key, message_value,
                    created_at, status, attempt_count, available_at, claimed_at,
                    sent_at, last_error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    record.dispatch_id,
                    record.project_id,
                    record.topic,
                    record.key,
                    record.value,
                    record.created_at.astimezone(timezone.utc).isoformat(),
                    record.status,
                    record.attempt_count,
                    None,
                    None,
                    None,
                    None,
                ),
            )
            if cursor.rowcount != 1:
                existing = self.get(record.dispatch_id)
                if self._payload(existing) != self._payload(record):
                    raise ValueError("dispatch ID already exists")
                return existing
        return record

    def get(self, dispatch_id: str) -> DispatchRecord:
        with self._lock:
            row = self._select(dispatch_id)
        if row is None:
            raise KeyError("unknown dispatch")
        return self._record(row)

    def claim_next(self, at: datetime, lease_seconds: int = 60) -> Optional[DispatchRecord]:
        if at.tzinfo is None:
            raise ValueError("claim timestamp must be timezone-aware")
        if lease_seconds < 1:
            raise ValueError("lease seconds must be positive")
        normalized = at.astimezone(timezone.utc)
        expired = normalized - timedelta(seconds=lease_seconds)
        with self._lock:
            self._connection.execute("BEGIN IMMEDIATE")
            try:
                row = self._connection.execute(
                    """
                    SELECT dispatch_id FROM dispatch_outbox
                    WHERE (status = 'PENDING' AND (available_at IS NULL OR available_at <= ?))
                       OR (status = 'CLAIMED' AND claimed_at <= ?)
                    ORDER BY created_at, dispatch_id LIMIT 1
                    """,
                    (normalized.isoformat(), expired.isoformat()),
                ).fetchone()
                if row is None:
                    self._connection.commit()
                    return None
                self._connection.execute(
                    """
                    UPDATE dispatch_outbox SET
                        status = 'CLAIMED', attempt_count = attempt_count + 1,
                        available_at = NULL, claimed_at = ?, last_error = NULL
                    WHERE dispatch_id = ?
                    """,
                    (normalized.isoformat(), row[0]),
                )
                claimed = self._select(row[0])
                self._connection.commit()
                return self._record(claimed)
            except Exception:
                self._connection.rollback()
                raise

    def mark_sent(self, dispatch_id: str, claimed_at: datetime, sent_at: datetime) -> None:
        if sent_at.tzinfo is None:
            raise ValueError("sent timestamp must be timezone-aware")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE dispatch_outbox SET
                    status = 'SENT', claimed_at = NULL, sent_at = ?, last_error = NULL
                WHERE dispatch_id = ? AND status = 'CLAIMED' AND claimed_at = ?
                """,
                (
                    sent_at.astimezone(timezone.utc).isoformat(),
                    dispatch_id,
                    claimed_at.astimezone(timezone.utc).isoformat(),
                ),
            )
            if cursor.rowcount != 1:
                raise ValueError("dispatch claim is not active")

    def release(
        self,
        dispatch_id: str,
        claimed_at: datetime,
        at: datetime,
        error: str,
        retry_after_seconds: int,
    ) -> None:
        if at.tzinfo is None:
            raise ValueError("release timestamp must be timezone-aware")
        if retry_after_seconds < 1:
            raise ValueError("retry delay must be positive")
        available_at = at.astimezone(timezone.utc) + timedelta(seconds=retry_after_seconds)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE dispatch_outbox SET
                    status = 'PENDING', available_at = ?, claimed_at = NULL,
                    last_error = ?
                WHERE dispatch_id = ? AND status = 'CLAIMED' AND claimed_at = ?
                """,
                (
                    available_at.isoformat(),
                    error,
                    dispatch_id,
                    claimed_at.astimezone(timezone.utc).isoformat(),
                ),
            )
            if cursor.rowcount != 1:
                raise ValueError("dispatch claim is not active")

    def purge_sent(self, before: datetime, limit: int = 1000) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM dispatch_outbox
                WHERE rowid IN (
                    SELECT rowid FROM dispatch_outbox
                    WHERE status = 'SENT' AND sent_at < ?
                    ORDER BY sent_at ASC
                    LIMIT ?
                )
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            )
            return cursor.rowcount

    def close(self) -> None:
        self._connection.close()

    def _select(self, dispatch_id: str):
        return self._connection.execute(
            """
            SELECT dispatch_id, project_id, topic, message_key, message_value,
                   created_at, status, attempt_count, available_at, claimed_at,
                   sent_at, last_error
            FROM dispatch_outbox WHERE dispatch_id = ?
            """,
            (dispatch_id,),
        ).fetchone()

    @staticmethod
    def _record(row) -> DispatchRecord:
        return DispatchRecord(
            row[0], row[1], row[2], row[3], bytes(row[4]), datetime.fromisoformat(row[5]),
            row[6], row[7], datetime.fromisoformat(row[8]) if row[8] else None,
            datetime.fromisoformat(row[9]) if row[9] else None,
            datetime.fromisoformat(row[10]) if row[10] else None, row[11],
        )

    @staticmethod
    def _payload(record: DispatchRecord):
        return (
            record.dispatch_id,
            record.project_id,
            record.topic,
            record.key,
            record.value,
            record.created_at.astimezone(timezone.utc),
        )


@dataclass(frozen=True)
class DispatchPublisherRun:
    attempted: int
    sent: int
    failed: int


class DispatchPublisher:
    def __init__(self, outbox, bus, retry_after_seconds: int = 15, lease_seconds: int = 60) -> None:
        self._outbox = outbox
        self._bus = bus
        self._retry_after_seconds = retry_after_seconds
        self._lease_seconds = lease_seconds

    def run_once(self, at: datetime, limit: int = 100) -> DispatchPublisherRun:
        attempted = sent = failed = 0
        for _ in range(limit):
            record = self._outbox.claim_next(at, self._lease_seconds)
            if record is None:
                break
            attempted += 1
            try:
                self._bus.publish(record.topic, record.key, record.value)
                self._outbox.mark_sent(record.dispatch_id, record.claimed_at, at)
                sent += 1
            except Exception as error:
                self._outbox.release(
                    record.dispatch_id,
                    record.claimed_at,
                    at,
                    str(error),
                    self._retry_after_seconds,
                )
                failed += 1
        return DispatchPublisherRun(attempted, sent, failed)