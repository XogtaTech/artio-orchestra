"""Notification routes and the evidence CLI's Master URL are own links.

Both carry an Artio-held credential (a Slack webhook path, a PagerDuty routing
key, a bearer token), so: https verified; plain http only to a literal
loopback address with ARTIO_ALLOW_LOOPBACK_HTTP=1; no credentials in the URL;
redirects refused; a link-local or metadata address refused when the URL is
read and again at the address actually dialled.
"""

import http.server
import json
import socket
import threading
from datetime import datetime, timezone

import pytest

from artio_orchestra_agent import evidence as evidence_cli
from artio_orchestra_identity import own_link
from artio_orchestra_master.app import NotificationDeliverySettings
from artio_orchestra_master.auth import JwksJwtAuthenticator
from artio_orchestra_master.notifications import Notification, WebhookNotificationTransport

AT = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)
NOTIFICATION = Notification("notification-1", "finance", "ops", "Run failed", "details", AT)


def _settings(route):
    return NotificationDeliverySettings.from_environment({
        "ARTIO_ALLOW_ENV_SECRETS": "1",
        "ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS": json.dumps({"ops": route}),
        "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://orchestra@db.example.test/orchestra",
    })


def _never(request, timeout):
    raise AssertionError("nothing may be sent to {}".format(request.full_url))


REFUSED_ROUTES = [
    # Plain http off the machine: the PagerDuty routing key would travel in clear.
    ({"type": "pagerduty", "url": "http://events.pagerduty.test/v2/enqueue", "routing_key": "r"}, "https"),
    ("http://hooks.example.test/artio", "https"),
    ("http://10.0.0.5/hook", "https"),
    # A name is not a literal loopback address, even with the flag.
    ("http://localhost:8080/hook", "literal loopback"),
    # Credentials in the URL.
    ("https://user:secret@hooks.example.test/artio", "credentials"),
    ("https://token@hooks.example.test/artio", "credentials"),
    # Link-local and metadata destinations.
    ("https://169.254.169.254/latest/meta-data", "metadata"),
    ("https://[fd00:ec2::254]/latest/meta-data", "metadata"),
    ("https://[fe80::1]/hook", "metadata"),
    ("https://[::ffff:169.254.169.254]/hook", "metadata"),
    ("ftp://hooks.example.test/artio", "https"),
]


@pytest.mark.parametrize("route, reason", REFUSED_ROUTES)
def test_a_route_breaking_the_own_link_rule_is_refused_at_load(route, reason, monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    with pytest.raises(ValueError, match=reason) as raised:
        _settings(route)
    # The channel is named; the URL, which may be the secret, is not.
    assert "channel ops" in str(raised.value)
    assert "secret" not in str(raised.value)


@pytest.mark.parametrize("route, reason", REFUSED_ROUTES)
def test_a_route_breaking_the_own_link_rule_is_refused_at_send(route, reason, monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    transport = WebhookNotificationTransport({"ops": route}, opener=_never)
    with pytest.raises(ValueError, match=reason):
        transport.send(NOTIFICATION)


def test_loopback_http_needs_the_development_flag(monkeypatch) -> None:
    monkeypatch.delenv("ARTIO_ALLOW_LOOPBACK_HTTP", raising=False)
    with pytest.raises(ValueError, match="ARTIO_ALLOW_LOOPBACK_HTTP=1"):
        _settings("http://127.0.0.1:8080/hook")
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    assert _settings("http://127.0.0.1:8080/hook").endpoints == {"ops": "http://127.0.0.1:8080/hook"}
    assert _settings("http://[::1]:8080/hook").endpoints == {"ops": "http://[::1]:8080/hook"}


class _Recorder(http.server.BaseHTTPRequestHandler):
    status = 200
    location = ""

    def do_POST(self):  # noqa: N802 - http.server API
        length = int(self.headers.get("Content-Length", "0"))
        self.server.requests.append((self.path, dict(self.headers), self.rfile.read(length)))
        self.send_response(self.status)
        if self.location:
            self.send_header("Location", self.location)
        self.send_header("Content-Type", "application/json")
        body = json.dumps({"run_id": "r1", "dispatch_id": "d1"}).encode()
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_GET = do_POST  # noqa: N815 - http.server API

    def log_message(self, *args):
        pass


def _serve(status=200, location=""):
    handler = type("Handler", (_Recorder,), {"status": status, "location": location})
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.requests = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def test_the_default_opener_delivers_to_an_allowed_loopback_route(monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    server = _serve()
    try:
        url = "http://127.0.0.1:{}/hook".format(server.server_address[1])
        WebhookNotificationTransport({"ops": url}).send(NOTIFICATION)
        assert server.requests[0][0] == "/hook"
        assert json.loads(server.requests[0][2])["notification_id"] == "notification-1"
    finally:
        server.shutdown()


def test_a_route_redirect_is_refused_and_the_target_never_reached(monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    target = _serve()
    source = _serve(302, "http://127.0.0.1:{}/elsewhere".format(target.server_address[1]))
    try:
        route = {
            "type": "pagerduty",
            "url": "http://127.0.0.1:{}/v2/enqueue".format(source.server_address[1]),
            "routing_key": "route-key",
        }
        with pytest.raises(OSError, match="redirect"):
            WebhookNotificationTransport({"ops": route}).send(NOTIFICATION)
        assert len(source.requests) == 1
        assert target.requests == []
    finally:
        source.shutdown()
        target.shutdown()


@pytest.mark.parametrize("address", [
    "169.254.169.254", "169.254.0.1", "fe80::1", "fd00:ec2::254", "::ffff:169.254.169.254",
])
def test_a_name_resolving_to_a_metadata_address_is_refused_at_connect(address, monkeypatch) -> None:
    # The URL passes every check when read; only the address dialled shows the
    # problem (DNS rebinding, or a name pointed at the metadata service).
    family = socket.AF_INET6 if ":" in address else socket.AF_INET
    sockaddr = (address, 443, 0, 0) if family == socket.AF_INET6 else (address, 443)
    resolved = []

    def getaddrinfo(host, port, *args, **kwargs):
        resolved.append(host)
        return [(family, socket.SOCK_STREAM, 6, "", sockaddr)]

    def connect(self, address):
        raise AssertionError("nothing may be dialled")

    monkeypatch.setattr(own_link.socket, "getaddrinfo", getaddrinfo)
    monkeypatch.setattr(own_link.socket.socket, "connect", connect)
    transport = WebhookNotificationTransport({"ops": "https://hooks.example.test/artio"})
    with pytest.raises(OSError, match="link-local or cloud metadata"):
        transport.send(NOTIFICATION)
    assert resolved == ["hooks.example.test"]


def test_http_proxy_is_not_used_for_loopback_http(monkeypatch) -> None:
    # Own links honour only HTTPS_PROXY (tests/unit/test_own_link_proxy.py);
    # plain http to loopback is always direct.
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    monkeypatch.setenv("http_proxy", "http://127.0.0.1:9")
    monkeypatch.setenv("HTTP_PROXY", "http://127.0.0.1:9")
    server = _serve()
    try:
        url = "http://127.0.0.1:{}/hook".format(server.server_address[1])
        WebhookNotificationTransport({"ops": url}).send(NOTIFICATION)
        assert len(server.requests) == 1
    finally:
        server.shutdown()


# -- evidence CLI --------------------------------------------------------------

@pytest.mark.parametrize("master, reason", [
    ("http://orchestra.example.test", "https"),
    ("http://localhost:8000", "literal loopback"),
    ("https://user:secret@orchestra.example.test", "credentials"),
    ("https://169.254.169.254", "metadata"),
])
def test_evidence_submit_refuses_a_master_breaking_the_own_link_rule(master, reason, monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    with pytest.raises(ValueError, match=reason):
        evidence_cli.submit(master, "finance", "r1", {"bundle": {}}, token="t0ken", opener=_never)


def test_evidence_cli_refuses_http_master_before_reading_key_or_token(tmp_path, capsys, monkeypatch) -> None:
    monkeypatch.delenv("ARTIO_ALLOW_LOOPBACK_HTTP", raising=False)
    monkeypatch.delenv("ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY", raising=False)
    code = evidence_cli.main([
        "submit", str(tmp_path / "bundle.json"),
        "--master", "http://orchestra.example.test", "--project", "finance", "--run", "r1",
        "--token-file", str(tmp_path / "token"),
    ])
    assert code == 1
    assert "--master must be an https:// URL" in capsys.readouterr().err


def test_evidence_submit_to_loopback_master_refuses_a_redirect(monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    target = _serve()
    master = _serve(307, "http://127.0.0.1:{}/stolen".format(target.server_address[1]))
    try:
        with pytest.raises(OSError, match="redirect"):
            evidence_cli.submit(
                "http://127.0.0.1:{}".format(master.server_address[1]),
                "finance", "r1", {"bundle": {}}, token="t0ken",
            )
        assert master.requests[0][1]["Authorization"] == "Bearer t0ken"
        # The bearer token is never replayed to the redirect's target.
        assert target.requests == []
    finally:
        master.shutdown()
        target.shutdown()


def test_evidence_submit_reaches_an_allowed_loopback_master(monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ALLOW_LOOPBACK_HTTP", "1")
    master = _serve(202)
    try:
        result = evidence_cli.submit(
            "http://127.0.0.1:{}".format(master.server_address[1]),
            "finance", "r1", {"bundle": {}}, token="t0ken",
        )
        assert result["dispatch_id"] == "d1"
        assert master.requests[0][0] == "/projects/finance/runs/r1/evidence"
    finally:
        master.shutdown()


# -- JWKS maximum stale age ------------------------------------------------------

@pytest.mark.parametrize("value", ["inf", "Infinity", "-inf", "nan", "0", "-1", "604801", "1e9", "day"])
def test_the_jwks_maximum_stale_age_is_finite_positive_and_capped(value) -> None:
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS"):
        JwksJwtAuthenticator.max_stale_seconds(value)
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS"):
        JwksJwtAuthenticator(
            "https://issuer.example/jwks", issuer="https://issuer.example",
            audience="artio-orchestra", max_stale_seconds=float(value) if value != "day" else value,
        )


def test_the_jwks_maximum_stale_age_accepts_up_to_seven_days() -> None:
    assert JwksJwtAuthenticator.max_stale_seconds("604800") == 7 * 24 * 60 * 60
    assert JwksJwtAuthenticator.max_stale_seconds("86400") == 86400
