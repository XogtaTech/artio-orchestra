"""Own links honour the customer's egress proxy, warned about and recorded.

HTTPS_PROXY/https_proxy (http://) with NO_PROXY/no_proxy is the
customer's infrastructure, read by the estate's one proxy rule (egressproxy,
tested against the shared vectors in test_proxy_conformance.py): the link goes through it as a CONNECT tunnel, TLS
end to end and verified against the destination, never the proxy. Every other
own-link rule still holds (https, no credentials in the URL, redirects
refused, a destination name resolving to a link-local or metadata address
refused); the address the proxy dials cannot be checked, which is said loudly
at startup and recorded on each delivery as via_proxy plus the redacted proxy.
Loopback and metadata names are always direct.
"""

import datetime as dt
import json
import logging
import socket
import ssl

import pytest

from artio_orchestra_agent import evidence as evidence_cli
from artio_orchestra_identity import own_link
from artio_orchestra_master.app import NotificationDeliverySettings
from artio_orchestra_master.notifications import (
    Notification,
    NotificationDeliveryWorker,
    PostgresNotificationOutbox,
    WebhookNotificationTransport,
)
from tests.egress_proxy_support import (
    PROXY_SECRET,
    PROXY_USER,
    PROXY_VARIABLES,
    connect_proxy,
    https_destination,
    make_pki,
    port,
    proxy_url,
)

AT = dt.datetime(2026, 12, 21, 9, 0, tzinfo=dt.timezone.utc)
NOTIFICATION = Notification("notification-1", "finance", "ops", "Run failed", "details", AT)
# The certificate names HOOKS only; OTHER resolves to the same server.
HOOKS = "hooks.artio.test"
OTHER = "other.artio.test"


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    return make_pki(tmp_path_factory.mktemp("pki"), [HOOKS])


@pytest.fixture
def trust_test_ca(pki, monkeypatch):
    # Still the default context (chain and hostname verified), trusting the test CA.
    monkeypatch.setattr(
        own_link, "_tls_context", lambda: ssl.create_default_context(cafile=pki["ca"]))


@pytest.fixture(autouse=True)
def test_names(monkeypatch):
    """No proxy variables from the machine running the tests, and the
    *.artio.test names resolving to 127.0.0.1 here."""
    for variable in PROXY_VARIABLES:
        monkeypatch.delenv(variable, raising=False)
    real_getaddrinfo = socket.getaddrinfo

    def getaddrinfo(host, port_number, *args, **kwargs):
        if isinstance(host, str) and host.endswith(".artio.test"):
            return real_getaddrinfo("127.0.0.1", port_number, *args, **kwargs)
        return real_getaddrinfo(host, port_number, *args, **kwargs)

    monkeypatch.setattr(socket, "getaddrinfo", getaddrinfo)


def _hook(server, host=HOOKS, path="/hook"):
    return "https://{}:{}{}".format(host, port(server), path)


# -- delivery through the proxy ---------------------------------------------------------

def test_delivery_goes_through_the_connect_proxy_with_tls_to_the_destination(
    pki, trust_test_ca, monkeypatch
) -> None:
    destination = https_destination(pki)
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url(proxy))
        WebhookNotificationTransport({"ops": _hook(destination)}).send(NOTIFICATION)
        assert len(proxy.tunnels) == 1
        method, target, headers = proxy.tunnels[0]
        assert (method, target) == ("CONNECT", "{}:{}".format(HOOKS, port(destination)))
        assert headers["Proxy-Authorization"].startswith("Basic ")
        assert destination.requests[0][0] == "/hook"
        assert json.loads(destination.requests[0][2])["notification_id"] == "notification-1"
        # The proxy carried ciphertext only: no Proxy-Authorization reaches the destination.
        assert "Proxy-Authorization" not in destination.requests[0][1]
    finally:
        proxy.shutdown()
        destination.shutdown()


def test_tls_through_the_proxy_is_verified_against_the_destination_not_the_proxy(
    pki, trust_test_ca, monkeypatch
) -> None:
    # The proxy is reached as HOOKS, which the certificate names; the
    # destination is OTHER, which it does not: verification must fail.
    destination = https_destination(pki)
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url(proxy, host=HOOKS))
        with pytest.raises(OSError) as raised:
            WebhookNotificationTransport({"ops": _hook(destination, OTHER)}).send(NOTIFICATION)
        assert "CERTIFICATE_VERIFY_FAILED" in str(raised.value) or isinstance(
            getattr(raised.value, "reason", None), ssl.SSLCertVerificationError)
        assert len(proxy.tunnels) == 1
        assert destination.requests == []
    finally:
        proxy.shutdown()
        destination.shutdown()


@pytest.mark.parametrize("scheme", ["https", "socks5", "socks5h"])
def test_a_proxy_scheme_python_cannot_reach_a_proxy_over_is_refused(scheme) -> None:
    # The rule: this runtime reaches a proxy over http:// only, and anything
    # else is refused at startup, naming the variable, never half used.
    with pytest.raises(ValueError, match="https_proxy") as raised:
        own_link.egress_proxy({"https_proxy": "{}://{}:{}@proxy.example.test:3128".format(
            scheme, PROXY_USER, PROXY_SECRET)})
    assert PROXY_SECRET not in str(raised.value)


def test_no_proxy_sends_the_named_destination_direct(pki, trust_test_ca, monkeypatch) -> None:
    destination = https_destination(pki)
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url(proxy))
        monkeypatch.setenv("NO_PROXY", "internal.example.test, artio.test")
        transport = WebhookNotificationTransport({"ops": _hook(destination)})
        assert transport.egress_proxy_for(NOTIFICATION) is None
        transport.send(NOTIFICATION)
        assert proxy.tunnels == []
        assert len(destination.requests) == 1
    finally:
        proxy.shutdown()
        destination.shutdown()


def test_http_proxy_never_carries_an_https_own_link(pki, trust_test_ca, monkeypatch) -> None:
    destination = https_destination(pki)
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTP_PROXY", proxy_url(proxy))
        monkeypatch.setenv("http_proxy", proxy_url(proxy))
        WebhookNotificationTransport({"ops": _hook(destination)}).send(NOTIFICATION)
        assert proxy.tunnels == []
        assert len(destination.requests) == 1
    finally:
        proxy.shutdown()
        destination.shutdown()


@pytest.mark.parametrize("url", [
    "https://127.0.0.1:8443/hook",
    "https://[::1]:8443/hook",
    "https://localhost:8443/hook",
    "https://metadata.google.internal/computeMetadata",
])
def test_loopback_and_metadata_names_are_never_proxied(url) -> None:
    environment = {"HTTPS_PROXY": "http://proxy.example.test:3128"}
    assert own_link.proxy_for_url(url, environment) is None
    assert own_link.proxy_for_url("https://hooks.slack.com/x", environment).redacted == "http://proxy.example.test:3128"


@pytest.mark.parametrize("entries, host, port_number, bypassed", [
    ("*", "hooks.slack.com", 443, True),
    ("slack.com", "hooks.slack.com", 443, True),
    (".slack.com", "hooks.slack.com", 443, True),
    ("*.slack.com", "hooks.slack.com", 443, True),
    ("slack.com", "notslack.com", 443, False),
    ("hooks.slack.com:8443", "hooks.slack.com", 443, False),
    ("hooks.slack.com:443", "hooks.slack.com", 443, True),
    ("10.0.0.0/8", "10.1.2.3", 443, True),
    ("10.0.0.0/8", "11.1.2.3", 443, False),
    ("[2001:db8::1]:443", "2001:db8::1", 443, True),
    ("[2001:db8::1]:8443", "2001:db8::1", 443, False),
    ("192.0.2.7:8443", "192.0.2.7", 443, False),
    (".slack.com", "slack.com", 443, False),
    ("", "hooks.slack.com", 443, False),
])
def test_no_proxy_entries(entries, host, port_number, bypassed) -> None:
    proxy = own_link.egress_proxy({"HTTPS_PROXY": "http://proxy.example.test:3128", "NO_PROXY": entries})
    assert proxy.bypassed(host, port_number) is bypassed


# -- configuration ----------------------------------------------------------------

MALFORMED_PROXIES = [
    "https://proxy.example.test:3128",
    "socks5://{}:{}@proxy.example.test:1080".format(PROXY_USER, PROXY_SECRET),
    "http://",
    "http://{}:{}@proxy.example.test:99999".format(PROXY_USER, PROXY_SECRET),
    "http://{}:{}@proxy.example.test:3128/path".format(PROXY_USER, PROXY_SECRET),
    "https://proxy.example.test:3128?x=1",
]


def _settings(environment):
    return NotificationDeliverySettings.from_environment({
        "ARTIO_ALLOW_ENV_SECRETS": "1",
        "ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS": json.dumps({"ops": "https://hooks.example.test/artio"}),
        "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://orchestra@db.example.test/orchestra",
        **environment,
    })


@pytest.mark.parametrize("value", MALFORMED_PROXIES)
@pytest.mark.parametrize("variable", ["HTTPS_PROXY", "https_proxy"])
def test_a_malformed_proxy_is_refused_at_startup_naming_the_variable(variable, value, monkeypatch) -> None:
    with pytest.raises(ValueError, match=variable) as raised:
        _settings({variable: value})
    assert PROXY_SECRET not in str(raised.value)
    monkeypatch.setenv(variable, value)
    with pytest.raises(ValueError, match=variable):
        WebhookNotificationTransport({"ops": "https://hooks.example.test/artio"})


def test_a_well_formed_proxy_is_accepted_at_startup() -> None:
    settings = _settings({"HTTPS_PROXY": "http://{}:{}@proxy.example.test:3128".format(PROXY_USER, PROXY_SECRET)})
    assert settings.endpoints == {"ops": "https://hooks.example.test/artio"}
    proxy = own_link.egress_proxy({"HTTPS_PROXY": "proxy.example.test"})
    assert (proxy.scheme, proxy.host, proxy.port, proxy.redacted) == (
        "http", "proxy.example.test", 80, "http://proxy.example.test:80")
    assert own_link.egress_proxy({"HTTPS_PROXY": "  "}) is None


def test_the_startup_warning_is_loud_once_and_redacted(caplog, monkeypatch) -> None:
    monkeypatch.setenv("HTTPS_PROXY", "http://{}:{}@proxy.example.test:3128".format(PROXY_USER, PROXY_SECRET))
    monkeypatch.setenv("NO_PROXY", "internal.example.test")
    monkeypatch.setattr(own_link, "_WARNED", set())
    with caplog.at_level(logging.WARNING, logger=own_link.LOGGER.name):
        WebhookNotificationTransport({"ops": "https://hooks.example.test/artio"})
        WebhookNotificationTransport({"ops": "https://hooks.example.test/artio"})
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "http://REDACTED@proxy.example.test:3128" in warnings[0]
    assert "internal.example.test" in warnings[0]
    assert "cannot be checked by Orchestra" in warnings[0]
    assert PROXY_SECRET not in caplog.text
    assert PROXY_USER not in caplog.text
    assert PROXY_SECRET not in repr(own_link.egress_proxy())


# -- every other rule still holds through a proxy ---------------------------------------

@pytest.mark.parametrize("address", ["169.254.169.254", "fd00:ec2::254", "::ffff:169.254.169.254"])
def test_a_destination_resolving_to_metadata_is_refused_with_a_proxy_set(address, monkeypatch) -> None:
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url(proxy))
        family = socket.AF_INET6 if ":" in address else socket.AF_INET
        sockaddr = (address, 443, 0, 0) if family == socket.AF_INET6 else (address, 443)
        real_getaddrinfo = socket.getaddrinfo

        def getaddrinfo(host, port_number, *args, **kwargs):
            if host == "hooks.example.test":
                return [(family, socket.SOCK_STREAM, 6, "", sockaddr)]
            return real_getaddrinfo(host, port_number, *args, **kwargs)

        monkeypatch.setattr(own_link.socket, "getaddrinfo", getaddrinfo)
        transport = WebhookNotificationTransport({"ops": "https://hooks.example.test/artio"})
        with pytest.raises(OSError, match="link-local or cloud metadata"):
            transport.send(NOTIFICATION)
        assert proxy.tunnels == []
    finally:
        proxy.shutdown()


@pytest.mark.parametrize("route", [
    "https://169.254.169.254/latest/meta-data",
    "https://[fd00:ec2::254]/latest/meta-data",
    "https://user:secret@hooks.example.test/artio",
    "http://hooks.example.test/artio",
])
def test_the_url_rules_still_hold_with_a_proxy_set(route, monkeypatch) -> None:
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url(proxy))
        with pytest.raises(ValueError):
            WebhookNotificationTransport({"ops": route}).send(NOTIFICATION)
        assert proxy.tunnels == []
    finally:
        proxy.shutdown()


def test_a_redirect_is_refused_through_the_proxy(pki, trust_test_ca, monkeypatch) -> None:
    target = https_destination(pki)
    source = https_destination(pki, 302, _hook(target, path="/elsewhere"))
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url(proxy))
        route = {"type": "pagerduty", "url": _hook(source, path="/v2/enqueue"), "routing_key": "route-key"}
        with pytest.raises(OSError, match="redirect"):
            WebhookNotificationTransport({"ops": route}).send(NOTIFICATION)
        assert len(source.requests) == 1
        assert target.requests == []
        assert [tunnel[1] for tunnel in proxy.tunnels] == ["{}:{}".format(HOOKS, port(source))]
    finally:
        proxy.shutdown()
        source.shutdown()
        target.shutdown()


# -- recorded on each delivery ------------------------------------------------------

def test_each_delivery_attempt_records_the_redacted_proxy(
    postgres_dsn, pki, trust_test_ca, monkeypatch
) -> None:
    destination = https_destination(pki)
    direct_destination = https_destination(pki)
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url(proxy))
        monkeypatch.setenv("NO_PROXY", "{}:{}".format(HOOKS, port(direct_destination)))
        outbox = PostgresNotificationOutbox(postgres_dsn)
        outbox.enqueue(Notification("sent-1", "finance", "ops", "A", "A", AT))
        outbox.enqueue(Notification("failed-1", "finance", "down", "B", "B", AT + dt.timedelta(seconds=1)))
        outbox.enqueue(Notification("direct-1", "finance", "direct", "C", "C", AT + dt.timedelta(seconds=2)))
        transport = WebhookNotificationTransport({
            "ops": _hook(destination),
            # Nothing listens there: the proxy cannot open the tunnel.
            "down": "https://{}:1/hook".format(HOOKS),
            "direct": _hook(direct_destination),
        })
        result = NotificationDeliveryWorker(outbox, transport).run_once(AT + dt.timedelta(minutes=1))
        assert result.attempted == 3
        redacted = "http://REDACTED@127.0.0.1:{}".format(port(proxy))
        sent = outbox.get("sent-1")
        assert (sent.status, sent.via_proxy, sent.proxy) == ("SENT", True, redacted)
        failed = outbox.get("failed-1")
        assert (failed.status, failed.via_proxy, failed.proxy) == ("PENDING", True, redacted)
        assert "refused the tunnel" in failed.last_error
        direct = outbox.get("direct-1")
        assert (direct.status, direct.via_proxy, direct.proxy) == ("SENT", False, None)
        assert len(direct_destination.requests) == 1
        for record in (sent, failed, direct):
            assert PROXY_SECRET not in repr(record)
            assert PROXY_USER not in repr(record)
    finally:
        proxy.shutdown()
        destination.shutdown()
        direct_destination.shutdown()


# -- evidence CLI ---------------------------------------------------------------------

def test_evidence_cli_warns_when_it_uses_a_proxy(tmp_path, capsys, monkeypatch) -> None:
    monkeypatch.setenv("HTTPS_PROXY", "http://{}:{}@proxy.example.test:3128".format(PROXY_USER, PROXY_SECRET))
    monkeypatch.delenv("ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY", raising=False)
    evidence_cli.main([
        "submit", str(tmp_path / "bundle.json"),
        "--master", "https://orchestra.example.test", "--project", "finance", "--run", "r1",
    ])
    err = capsys.readouterr().err
    assert "EGRESS PROXY IN USE" in err
    assert "proxy http://REDACTED@proxy.example.test:3128" in err
    assert "cannot be checked by Orchestra" in err
    assert PROXY_SECRET not in err


def test_evidence_cli_refuses_a_malformed_proxy(tmp_path, capsys, monkeypatch) -> None:
    monkeypatch.setenv("https_proxy", "socks5://{}:{}@proxy.example.test:1080".format(PROXY_USER, PROXY_SECRET))
    code = evidence_cli.main([
        "submit", str(tmp_path / "bundle.json"),
        "--master", "https://orchestra.example.test", "--project", "finance", "--run", "r1",
    ])
    err = capsys.readouterr().err
    assert code == 1
    assert "https_proxy" in err
    assert PROXY_SECRET not in err


def test_evidence_submit_goes_through_the_proxy(pki, trust_test_ca, monkeypatch) -> None:
    master = https_destination(pki, 202)
    proxy = connect_proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", proxy_url(proxy))
        result = evidence_cli.submit(
            "https://{}:{}".format(HOOKS, port(master)), "finance", "r1", {"bundle": {}}, token="t0ken")
        assert result["dispatch_id"] == "d1"
        assert master.requests[0][1]["Authorization"] == "Bearer t0ken"
        # The bearer token travelled inside the tunnel; the proxy never saw it.
        assert all("Authorization" not in headers for _, _, headers in proxy.tunnels)
    finally:
        proxy.shutdown()
        master.shutdown()
