import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from threading import RLock
from typing import Any, Callable, List, Mapping, Optional
from urllib.request import Request

from artio_orchestra_identity.own_link import (
    egress_proxy,
    open_own_link,
    proxy_for_url,
    require_own_link_url,
    warn_egress_proxy,
)

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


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
    # The last delivery attempt went through the customer's egress proxy
    # (redacted scheme://host:port); the address it reached is the proxy's choice.
    via_proxy: bool = False
    proxy: Optional[str] = None


class PostgresNotificationOutbox:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "notifications")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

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
            or notification.via_proxy
            or notification.proxy is not None
        ):
            raise ValueError("new notification must have pending delivery state")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT INTO notification_outbox (
                    notification_id, project_id, channel, subject, message,
                    created_at, status, attempt_count, available_at, claimed_at,
                    last_error
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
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
                       claimed_at, last_error, via_proxy, proxy
                FROM notification_outbox WHERE notification_id = %s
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
                       claimed_at, last_error, via_proxy, proxy
                FROM notification_outbox WHERE project_id = %s
                ORDER BY created_at DESC, notification_id DESC LIMIT %s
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
            self._connection.begin_serialized()
            try:
                row = self._connection.execute(
                    """
                    SELECT notification_id FROM notification_outbox
                    WHERE (status = 'PENDING' AND (available_at IS NULL OR available_at <= %s))
                       OR (status = 'CLAIMED' AND claimed_at <= %s)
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
                        available_at = NULL, claimed_at = %s, last_error = NULL
                    WHERE notification_id = %s
                    """,
                    (normalized.isoformat(), row[0]),
                )
                claimed = self._select(row[0])
                self._connection.commit()
                return claimed
            except Exception:
                self._connection.rollback()
                raise

    def mark_sent(self, notification_id: str, claimed_at: datetime, proxy: Optional[str] = None) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE notification_outbox SET
                    status = 'SENT', available_at = NULL, claimed_at = NULL,
                    via_proxy = %s, proxy = %s
                WHERE notification_id = %s AND status = 'CLAIMED' AND claimed_at = %s
                """,
                (proxy is not None, proxy, notification_id, claimed_at.astimezone(timezone.utc).isoformat()),
            )
            if cursor.rowcount != 1:
                raise ValueError("notification claim is not active")

    def release(
        self,
        notification_id: str,
        claimed_at: datetime,
        at: datetime,
        error: str,
        retry_after_seconds: int,
        proxy: Optional[str] = None,
    ) -> None:
        if at.tzinfo is None:
            raise ValueError("release timestamp must be timezone-aware")
        available_at = at.astimezone(timezone.utc) + timedelta(seconds=retry_after_seconds)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE notification_outbox SET
                    status = 'PENDING', available_at = %s, claimed_at = NULL,
                    last_error = %s, via_proxy = %s, proxy = %s
                WHERE notification_id = %s AND status = 'CLAIMED' AND claimed_at = %s
                """,
                (
                    available_at.isoformat(), error, proxy is not None, proxy,
                    notification_id, claimed_at.astimezone(timezone.utc).isoformat(),
                ),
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
                WHERE ctid = ANY (ARRAY(
                    SELECT ctid FROM notification_outbox
                    WHERE status = 'SENT' AND created_at < %s
                    ORDER BY created_at ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                ))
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
            bool(row[11]),
            row[12],
        )

    def _select(self, notification_id: str) -> Notification:
        row = self._connection.execute(
            """
            SELECT notification_id, project_id, channel, subject, message,
                   created_at, status, attempt_count, available_at,
                   claimed_at, last_error, via_proxy, proxy
            FROM notification_outbox WHERE notification_id = %s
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
            proxy: Optional[str] = None
            try:
                # Recorded on the attempt: did it go through the customer's
                # egress proxy (redacted scheme://host:port), whose dialled address
                # Orchestra cannot check?
                egress = getattr(self._transport, "egress_proxy_for", None)
                proxy = egress(notification) if egress is not None else None
                self._transport.send(notification)
                self._outbox.mark_sent(notification.notification_id, notification.claimed_at, proxy)
                sent += 1
            except Exception as error:
                self._outbox.release(
                    notification.notification_id,
                    notification.claimed_at,
                    at,
                    str(error),
                    self._retry_after_seconds,
                    proxy,
                )
                failed += 1
        return NotificationDeliveryRun(attempted, sent, failed)


# The keys each notification route type reads; any other key is a mistake.
_ROUTE_KEYS = {
    "webhook": frozenset({"type", "url"}),
    "slack": frozenset({"type", "url"}),
    "pagerduty": frozenset({"type", "url", "routing_key", "severity"}),
    "email": frozenset({"type", "url", "to", "from"}),
}


class WebhookNotificationTransport:
    """Posts notifications to the configured routes.

    A route carries an Artio-held credential (a Slack webhook path, a PagerDuty
    routing key, a provider token), so its URL follows the own-link rule
    (``require_own_link_url``): https verified, plain http only to a literal
    loopback address with ARTIO_ALLOW_LOOPBACK_HTTP=1, no credentials in the
    URL, never a link-local or metadata address. The rule is checked when the
    routes are loaded and again on every send; the default opener also checks
    the address it connects to after DNS resolution and refuses redirects.

    The customer's HTTPS_PROXY is honoured (NO_PROXY respected): a malformed
    value is refused here, a configured proxy is warned about loudly once, and
    ``egress_proxy_for`` names the proxy (redacted) each attempt goes through,
    which the delivery worker records on the notification.
    """

    def __init__(
        self,
        endpoints: Mapping[str, Any],
        timeout_seconds: float = 10.0,
        opener: Callable[..., Any] = open_own_link,
        environment: Optional[Mapping[str, str]] = None,
    ) -> None:
        self._endpoints = dict(endpoints)
        self._timeout_seconds = timeout_seconds
        self._opener = opener
        self._environment = environment
        proxy = egress_proxy(environment)
        if proxy is not None:
            warn_egress_proxy(proxy, "notification delivery")

    def egress_proxy_for(self, notification: Notification) -> Optional[str]:
        """The redacted proxy (scheme://host:port) this notification's route goes
        through, or None for a direct connection."""
        configured = self._endpoints.get(notification.channel)
        if configured is None:
            return None
        route = self._route(configured, notification.channel)
        proxy = proxy_for_url(route["url"], self._environment)
        return proxy.redacted if proxy is not None else None

    def send(self, notification: Notification) -> None:
        configured = self._endpoints.get(notification.channel)
        if configured is None:
            raise ValueError("unknown notification channel: {}".format(notification.channel))
        route = self._route(configured, notification.channel)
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
    def _route(configured: Any, channel: str = "") -> Mapping[str, str]:
        if isinstance(configured, str) and configured.strip():
            configured = {"type": "webhook", "url": configured}
        if not isinstance(configured, dict):
            raise ValueError("notification route must be a URL or object")
        route = {
            str(key): str(value)
            for key, value in configured.items()
            if value is not None
        }
        route_type = route.get("type", "").lower()
        if route_type not in _ROUTE_KEYS:
            raise ValueError("notification route type is unsupported")
        unknown = set(route) - _ROUTE_KEYS[route_type]
        if unknown:
            # A misspelt key (routing-key, sevrity) is refused, never ignored.
            raise ValueError("notification route of type {} has unknown key(s): {}".format(
                route_type, ", ".join(sorted(unknown))))
        if not route.get("url", "").strip():
            raise ValueError("notification route URL is required")
        require_own_link_url(
            route["url"],
            "notification route URL for channel {}".format(channel) if channel else "notification route URL",
        )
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