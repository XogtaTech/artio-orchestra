from datetime import datetime, timedelta, timezone
import json
import sqlite3

import pytest

from artio_orchestra_master.notifications import Notification, NotificationDeliveryRun, NotificationDeliveryWorker, SQLiteNotificationOutbox, WebhookNotificationTransport


def test_notification_outbox_is_idempotent_and_project_scoped(tmp_path) -> None:
    database = tmp_path / "master.db"
    value = Notification(
        "notification-1",
        "finance",
        "finance-ops",
        "daily-ledger failed",
        "Run run-1 ended with FAILED",
        datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc),
    )
    outbox = SQLiteNotificationOutbox(database)

    assert outbox.enqueue(value) == value
    assert outbox.enqueue(value) == value
    assert outbox.list_for_project("finance") == [value]
    assert outbox.list_for_project("marketing") == []
    outbox.close()

    assert SQLiteNotificationOutbox(database).get("notification-1") == value


def test_notification_id_cannot_change_payload() -> None:
    outbox = SQLiteNotificationOutbox()
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    outbox.enqueue(Notification("notification-1", "finance", "ops", "A", "A", at))

    with pytest.raises(ValueError, match="already exists"):
        outbox.enqueue(Notification("notification-1", "finance", "ops", "B", "B", at))


def test_outcome_redelivery_is_idempotent_after_notification_is_sent() -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    value = Notification("notification-1", "finance", "ops", "A", "A", at)
    outbox = SQLiteNotificationOutbox()
    outbox.enqueue(value)
    claimed = outbox.claim_next(at)
    outbox.mark_sent(claimed.notification_id, claimed.claimed_at)

    existing = outbox.enqueue(value)

    assert existing.status == "SENT"
    assert existing.attempt_count == 1


def test_enqueue_rejects_prepopulated_delivery_state() -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)

    with pytest.raises(ValueError, match="pending delivery state"):
        SQLiteNotificationOutbox().enqueue(
            Notification("notification-1", "finance", "ops", "A", "A", at, status="SENT")
        )


def test_only_one_connection_claims_a_notification_until_lease_expires(tmp_path) -> None:
    database = tmp_path / "master.db"
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    first = SQLiteNotificationOutbox(database)
    second = SQLiteNotificationOutbox(database)
    first.enqueue(Notification("notification-1", "finance", "ops", "A", "A", at))

    claimed = first.claim_next(at)

    assert claimed.status == "CLAIMED"
    assert claimed.attempt_count == 1
    assert second.claim_next(at) is None
    reclaimed = second.claim_next(at + timedelta(seconds=61))
    assert reclaimed.notification_id == "notification-1"
    assert reclaimed.attempt_count == 2

    with pytest.raises(ValueError, match="claim is not active"):
        first.mark_sent(claimed.notification_id, claimed.claimed_at)


def test_delivery_worker_marks_successful_notifications_sent() -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    outbox = SQLiteNotificationOutbox()
    outbox.enqueue(Notification("notification-1", "finance", "ops", "A", "A", at))
    sent = []

    class Transport:
        def send(self, notification) -> None:
            sent.append(notification.notification_id)

    result = NotificationDeliveryWorker(outbox, Transport()).run_once(at)

    assert result == NotificationDeliveryRun(1, 1, 0)
    assert sent == ["notification-1"]
    assert outbox.get("notification-1").status == "SENT"


def test_delivery_worker_delays_failed_notifications_and_continues() -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    outbox = SQLiteNotificationOutbox()
    outbox.enqueue(Notification("notification-1", "finance", "ops", "A", "A", at))
    outbox.enqueue(Notification("notification-2", "finance", "ops", "B", "B", at))

    class Transport:
        def send(self, notification) -> None:
            if notification.notification_id == "notification-1":
                raise RuntimeError("channel unavailable")

    result = NotificationDeliveryWorker(outbox, Transport(), retry_after_seconds=30).run_once(at)

    assert result == NotificationDeliveryRun(2, 1, 1)
    failed = outbox.get("notification-1")
    assert failed.status == "PENDING"
    assert failed.last_error == "channel unavailable"
    assert failed.available_at == at + timedelta(seconds=30)
    assert outbox.get("notification-2").status == "SENT"
    assert outbox.claim_next(at + timedelta(seconds=29)) is None


def test_purge_sent_removes_old_rows_in_bounded_batches() -> None:
    outbox = SQLiteNotificationOutbox()
    old = datetime(2026, 7, 1, tzinfo=timezone.utc)
    recent = datetime(2026, 7, 30, tzinfo=timezone.utc)
    outbox.enqueue(Notification("old", "finance", "ops", "A", "A", old))
    outbox.enqueue(Notification("recent", "finance", "ops", "B", "B", recent))
    old_claim = outbox.claim_next(old)
    outbox.mark_sent(old_claim.notification_id, old_claim.claimed_at)
    recent_claim = outbox.claim_next(recent)
    outbox.mark_sent(recent_claim.notification_id, recent_claim.claimed_at)

    assert outbox.purge_sent(recent, limit=1) == 1
    with pytest.raises(KeyError):
        outbox.get("old")
    assert outbox.get("recent").status == "SENT"


def test_purge_sent_preserves_pending_and_claimed_rows() -> None:
    outbox = SQLiteNotificationOutbox()
    created = datetime(2026, 7, 1, tzinfo=timezone.utc)
    outbox.enqueue(Notification("pending", "finance", "ops", "A", "A", created))
    outbox.enqueue(Notification("claimed", "finance", "ops", "B", "B", created))
    outbox.claim_next(created)

    assert outbox.purge_sent(datetime(2026, 7, 30, tzinfo=timezone.utc)) == 0
    assert outbox.get("pending").status == "PENDING"
    assert outbox.get("claimed").status == "CLAIMED"


def test_notification_schema_v1_upgrades_without_losing_records(tmp_path) -> None:
    database = tmp_path / "master.db"
    connection = sqlite3.connect(str(database))
    connection.executescript(
        """
        CREATE TABLE notification_outbox (
            notification_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            subject TEXT NOT NULL,
            message TEXT NOT NULL,
            created_at TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('PENDING', 'SENT'))
        );
        CREATE TABLE artio_orchestra_schema_versions (
            component TEXT PRIMARY KEY,
            version INTEGER NOT NULL,
            updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
        );
        INSERT INTO artio_orchestra_schema_versions (component, version) VALUES ('notifications', 1);
        INSERT INTO notification_outbox VALUES (
            'notification-1', 'finance', 'ops', 'A', 'A',
            '2026-07-31T13:00:00+00:00', 'PENDING'
        );
        """
    )
    connection.close()

    outbox = SQLiteNotificationOutbox(database)

    assert outbox.get("notification-1").attempt_count == 0
    assert outbox.claim_next(datetime(2026, 7, 31, 13, 1, tzinfo=timezone.utc)).status == "CLAIMED"


def test_webhook_transport_resolves_configured_channel_and_posts_json() -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    requests = []

    class Response:
        def close(self) -> None:
            pass

    def open_request(request, timeout):
        requests.append((request, timeout))
        return Response()

    transport = WebhookNotificationTransport(
        {"ops": "https://hooks.example.test/artio-orchestra"},
        timeout_seconds=3,
        opener=open_request,
    )

    transport.send(Notification("notification-1", "finance", "ops", "A", "B", at))

    request, timeout = requests[0]
    assert request.full_url == "https://hooks.example.test/artio-orchestra"
    assert request.get_method() == "POST"
    assert request.get_header("Content-type") == "application/json"
    assert json.loads(request.data)["notification_id"] == "notification-1"
    assert timeout == 3


def test_webhook_transport_rejects_unknown_channel() -> None:
    notification = Notification(
        "notification-1", "finance", "unknown", "A", "B",
        datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc),
    )

    with pytest.raises(ValueError, match="unknown notification channel"):
        WebhookNotificationTransport({}).send(notification)


@pytest.mark.parametrize(
    "route, expected",
    [
        (
            {"type": "slack", "url": "https://hooks.slack.test/1"},
            {"text": "Run failed: warehouse unavailable"},
        ),
        (
            {
                "type": "pagerduty",
                "url": "https://events.pagerduty.test/v2/enqueue",
                "routing_key": "route-key",
                "severity": "critical",
            },
            {"event_action": "trigger", "dedup_key": "notification-1"},
        ),
        (
            {
                "type": "email",
                "url": "https://email-provider.test/send",
                "to": "finance@example.test",
                "from": "alerts@example.test",
            },
            {"to": "finance@example.test", "subject": "Run failed"},
        ),
    ],
)
def test_typed_notification_routes_render_provider_payloads(route, expected) -> None:
    requests = []

    class Response:
        def close(self) -> None:
            pass

    transport = WebhookNotificationTransport(
        {"finance": route},
        opener=lambda request, timeout: requests.append(request) or Response(),
    )
    transport.send(Notification(
        "notification-1",
        "finance",
        "finance",
        "Run failed",
        "warehouse unavailable",
        datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc),
    ))

    payload = json.loads(requests[0].data)
    for key, value in expected.items():
        assert payload[key] == value


def test_pagerduty_route_requires_routing_key() -> None:
    notification = Notification(
        "notification-1", "finance", "pager", "A", "B",
        datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc),
    )

    with pytest.raises(ValueError, match="requires routing_key"):
        WebhookNotificationTransport({
            "pager": {"type": "pagerduty", "url": "https://events.example.test"}
        }).send(notification)