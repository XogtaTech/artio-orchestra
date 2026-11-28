import sqlite3
import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import RLock
from typing import Any, Callable, List, Mapping, Optional, Union
from urllib.request import Request, urlopen

from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns


@dataclass(frozen=True)
class Notification:
    notification_id: str
    project_id: str
    channel: str
    subject: str
    message: str
    created_at: datetime
    status: str = "PENDING"
    attempt_count: int = 0
    available_at: Optional[datetime] = None
    claimed_at: Optional[datetime] = None
    last_error: Optional[str] = None


def _upgrade_notification_outbox(connection: sqlite3.Connection) -> None:
    columns = {row[1] for row in connection.execute("PRAGMA table_info(notification_outbox)")}
    if "attempt_count" in columns:
        return
    connection.execute("ALTER TABLE notification_outbox RENAME TO notification_outbox_v1")
    connection.execute(
        """
        CREATE TABLE notification_outbox (
            notification_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            subject TEXT NOT NULL,
            message TEXT NOT NULL,
            created_at TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('PENDING', 'CLAIMED', 'SENT')),
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            available_at TEXT,
            claimed_at TEXT,
            last_error TEXT
        )
        """
    )
    connection.execute(
        """
        INSERT INTO notification_outbox (
            notification_id, project_id, channel, subject, message, created_at, status
        )
        SELECT notification_id, project_id, channel, subject, message, created_at, status
        FROM notification_outbox_v1
        """
    )
    connection.execute("DROP TABLE notification_outbox_v1")


class SQLiteNotificationOutbox:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS notification_outbox (
                    notification_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    channel TEXT NOT NULL,
                    subject TEXT NOT NULL,
                    message TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('PENDING', 'CLAIMED', 'SENT')),
                    attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
                    available_at TEXT,
                    claimed_at TEXT,
                    last_error TEXT
                )
                """
            )
        migrate_sqlite(
            self._connection,
            "notifications",
            (SQLiteMigration(1, require_columns({
                "notification_outbox": (
                    "notification_id", "project_id", "channel", "subject",
                    "message", "created_at", "status",
                ),
            })), SQLiteMigration(2, _upgrade_notification_outbox)),
        )
        with self._connection:
            self._connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_notification_outbox_sent_created_at
                ON notification_outbox (created_at)
                WHERE status = 'SENT'
                """
            )

    def enqueue(self, notification: Notification) -> Notification:
        if notification.created_at.tzinfo is None:
            raise ValueError("notification timestamp must be timezone-aware")
        if not notification.channel.strip():
            raise ValueError("notification channel is required")
        if (
            notification.status != "PENDING"
            or notification.attempt_count != 0
            or notification.available_at is not None
            or notification.claimed_at is not None
            or notification.last_error is not None
        ):
            raise ValueError("new notification must have pending delivery state")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT OR IGNORE INTO notification_outbox (
                    notification_id, project_id, channel, subject, message,
                    created_at, status, attempt_count, available_at, claimed_at,
                    last_error
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    notification.notification_id,
                    notification.project_id,
                    notification.channel,
                    notification.subject,
                    notification.message,
                    notification.created_at.astimezone(timezone.utc).isoformat(),
                    notification.status,
                    notification.attempt_count,
                    notification.available_at.isoformat() if notification.available_at else None,
                    notification.claimed_at.isoformat() if notification.claimed_at else None,
                    notification.last_error,
                ),
            )
            if cursor.rowcount != 1:
                existing = self.get(notification.notification_id)
                if self._payload(existing) != self._payload(notification):
                    raise ValueError("notification ID already exists")
                return existing
        return notification

    def get(self, notification_id: str) -> Notification:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT notification_id, project_id, channel, subject, message,
                       created_at, status, attempt_count, available_at,
                       claimed_at, last_error
                FROM notification_outbox WHERE notification_id = ?
                """,
                (notification_id,),
            ).fetchone()
        if row is None:
            raise KeyError("unknown notification")
        return self._notification(row)

    def list_for_project(self, project_id: str, limit: int = 100) -> List[Notification]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT notification_id, project_id, channel, subject, message,
                       created_at, status, attempt_count, available_at,
                       claimed_at, last_error
                FROM notification_outbox WHERE project_id = ?
                ORDER BY created_at DESC, notification_id DESC LIMIT ?
                """,
                (project_id, limit),
            ).fetchall()
        return [
            self._notification(row)
            for row in rows
        ]

    def claim_next(self, at: datetime, lease_seconds: int = 60) -> Optional[Notification]:
        if at.tzinfo is None:
            raise ValueError("claim timestamp must be timezone-aware")
        normalized = at.astimezone(timezone.utc)
        expired = normalized - timedelta(seconds=lease_seconds)
        with self._lock:
            self._connection.execute("BEGIN IMMEDIATE")
            try:
                row = self._connection.execute(
                    """
                    SELECT notification_id FROM notification_outbox
                    WHERE (status = 'PENDING' AND (available_at IS NULL OR available_at <= ?))
                       OR (status = 'CLAIMED' AND claimed_at <= ?)
                    ORDER BY created_at, notification_id LIMIT 1
                    """,
                    (normalized.isoformat(), expired.isoformat()),
                ).fetchone()
                if row is None:
                    self._connection.commit()
                    return None
                self._connection.execute(
                    """
                    UPDATE notification_outbox SET
                        status = 'CLAIMED', attempt_count = attempt_count + 1,
                        available_at = NULL, claimed_at = ?, last_error = NULL
                    WHERE notification_id = ?
                    """,
                    (normalized.isoformat(), row[0]),
                )
                claimed = self._select(row[0])
                self._connection.commit()
                return claimed
            except Exception:
                self._connection.rollback()
                raise

    def mark_sent(self, notification_id: str, claimed_at: datetime) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE notification_outbox SET
                    status = 'SENT', available_at = NULL, claimed_at = NULL
                WHERE notification_id = ? AND status = 'CLAIMED' AND claimed_at = ?
                """,
                (notification_id, claimed_at.astimezone(timezone.utc).isoformat()),
            )
            if cursor.rowcount != 1:
                raise ValueError("notification claim is not active")

    def release(self, notification_id: str, claimed_at: datetime, at: datetime, error: str, retry_after_seconds: int) -> None:
        if at.tzinfo is None:
            raise ValueError("release timestamp must be timezone-aware")
        available_at = at.astimezone(timezone.utc) + timedelta(seconds=retry_after_seconds)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE notification_outbox SET
                    status = 'PENDING', available_at = ?, claimed_at = NULL,
                    last_error = ?
                WHERE notification_id = ? AND status = 'CLAIMED' AND claimed_at = ?
                """,
                (available_at.isoformat(), error, notification_id, claimed_at.astimezone(timezone.utc).isoformat()),
            )
            if cursor.rowcount != 1:
                raise ValueError("notification claim is not active")

    def purge_sent(self, before: datetime, limit: int = 1000) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM notification_outbox
                WHERE rowid IN (
                    SELECT rowid FROM notification_outbox
                    WHERE status = 'SENT' AND created_at < ?
                    ORDER BY created_at ASC
                    LIMIT ?
                )
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            )
            return cursor.rowcount

    def close(self) -> None:
        self._connection.close()

    @staticmethod
    def _notification(row) -> Notification:
        return Notification(
            row[0], row[1], row[2], row[3], row[4], datetime.fromisoformat(row[5]), row[6], row[7],
            datetime.fromisoformat(row[8]) if row[8] else None,
            datetime.fromisoformat(row[9]) if row[9] else None,
            row[10],
        )

    def _select(self, notification_id: str) -> Notification:
        row = self._connection.execute(
            """
            SELECT notification_id, project_id, channel, subject, message,
                   created_at, status, attempt_count, available_at,
                   claimed_at, last_error
            FROM notification_outbox WHERE notification_id = ?
            """,
            (notification_id,),
        ).fetchone()
        if row is None:
            raise KeyError("unknown notification")
        return self._notification(row)

    @staticmethod
    def _payload(notification: Notification):
        return (
            notification.notification_id,
            notification.project_id,
            notification.channel,
            notification.subject,
            notification.message,
            notification.created_at.astimezone(timezone.utc),
        )


@dataclass(frozen=True)
class NotificationDeliveryRun:
    attempted: int
    sent: int
    failed: int


class NotificationDeliveryWorker:
    def __init__(self, outbox, transport, retry_after_seconds: int = 60, lease_seconds: int = 60) -> None:
        self._outbox = outbox
        self._transport = transport
        self._retry_after_seconds = retry_after_seconds
        self._lease_seconds = lease_seconds

    def run_once(self, at: datetime, limit: int = 100) -> NotificationDeliveryRun:
        attempted = sent = failed = 0
        for _ in range(limit):
            notification = self._outbox.claim_next(at, self._lease_seconds)
            if notification is None:
                break
            attempted += 1
            try:
                self._transport.send(notification)
                self._outbox.mark_sent(notification.notification_id, notification.claimed_at)
                sent += 1
            except Exception as error:
                self._outbox.release(
                    notification.notification_id,
                    notification.claimed_at,
                    at,
                    str(error),
                    self._retry_after_seconds,
                )
                failed += 1
        return NotificationDeliveryRun(attempted, sent, failed)


class WebhookNotificationTransport:
    def __init__(
        self,
        endpoints: Mapping[str, Any],
        timeout_seconds: float = 10.0,
        opener: Callable[..., Any] = urlopen,
    ) -> None:
        self._endpoints = dict(endpoints)
        self._timeout_seconds = timeout_seconds
        self._opener = opener

    def send(self, notification: Notification) -> None:
        configured = self._endpoints.get(notification.channel)
        if configured is None:
            raise ValueError("unknown notification channel: {}".format(notification.channel))
        route = self._route(configured)
        payload = json.dumps(self._payload(route, notification)).encode("utf-8")
        request = Request(
            route["url"],
            data=payload,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        response = self._opener(request, timeout=self._timeout_seconds)
        response.close()

    @staticmethod
    def _route(configured: Any) -> Mapping[str, str]:
        if isinstance(configured, str) and configured.strip():
            return {"type": "webhook", "url": configured}
        if not isinstance(configured, dict):
            raise ValueError("notification route must be a URL or object")
        route = {
            str(key): str(value)
            for key, value in configured.items()
            if value is not None
        }
        route_type = route.get("type", "").lower()
        if route_type not in {"webhook", "slack", "pagerduty", "email"}:
            raise ValueError("notification route type is unsupported")
        if not route.get("url", "").strip():
            raise ValueError("notification route URL is required")
        if route_type == "pagerduty" and not route.get("routing_key", "").strip():
            raise ValueError("PagerDuty route requires routing_key")
        if route_type == "email" and not route.get("to", "").strip():
            raise ValueError("email route requires to")
        return route

    @staticmethod
    def _payload(route: Mapping[str, str], notification: Notification) -> Mapping[str, Any]:
        common = {
            "notification_id": notification.notification_id,
            "project_id": notification.project_id,
            "channel": notification.channel,
            "subject": notification.subject,
            "message": notification.message,
            "created_at": notification.created_at.isoformat(),
        }
        route_type = route["type"]
        if route_type == "slack":
            return {
                "text": "{}: {}".format(notification.subject, notification.message),
                "metadata": common,
            }
        if route_type == "pagerduty":
            return {
                "routing_key": route["routing_key"],
                "event_action": "trigger",
                "dedup_key": notification.notification_id,
                "payload": {
                    "summary": notification.subject,
                    "source": "artio-orchestra/{}".format(notification.project_id),
                    "severity": route.get("severity", "error"),
                    "custom_details": common,
                },
            }
        if route_type == "email":
            return {
                "to": route["to"],
                "from": route.get("from", "artio-orchestra@localhost"),
                "subject": notification.subject,
                "text": notification.message,
                "metadata": common,
            }
        return common