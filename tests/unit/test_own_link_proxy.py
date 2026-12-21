"""Own links honour the customer's egress proxy, warned about and recorded.

HTTPS_PROXY/https_proxy (http:// or https://) with NO_PROXY/no_proxy is the
customer's infrastructure: the link goes through it as a CONNECT tunnel, TLS
end to end and verified against the destination, never the proxy. Every other
own-link rule still holds (https, no credentials in the URL, redirects
refused, a destination name resolving to a link-local or metadata address
refused); the address the proxy dials cannot be checked, which is said loudly
at startup and recorded on each delivery as via_proxy plus the redacted proxy.
"""

import datetime as dt
import http.server
import json
import logging
import select
import socket
import socketserver
import ssl
import threading

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

from artio_orchestra_agent import evidence as evidence_cli
from artio_orchestra_identity import own_link
from artio_orchestra_master.app import NotificationDeliverySettings
from artio_orchestra_master.notifications import (
    Notification,
    NotificationDeliveryWorker,
    PostgresNotificationOutbox,
    WebhookNotificationTransport,
)

AT = dt.datetime(2026, 12, 21, 9, 0, tzinfo=dt.timezone.utc)
NOTIFICATION = Notification("notification-1", "finance", "ops", "Run failed", "details", AT)
PROXY_USER = "proxy-user"
PROXY_SECRET = "pr0xy-s3cret"


# -- certificates -----------------------------------------------------------------

def _name(common_name):
    return x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])


def _certificate(subject, issuer, public_key, signing_key, alternative_names=None, ca=False):
    now = dt.datetime.now(dt.timezone.utc)
    builder = (
        x509.CertificateBuilder()
        .subject_name(_name(subject))
        .issuer_name(_name(issuer))
        .public_key(public_key)
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - dt.timedelta(minutes=5))
        .not_valid_after(now + dt.timedelta(hours=1))
        .add_extension(x509.BasicConstraints(ca=ca, path_length=None), critical=True)
        # Python 3.13+ verifies strictly (VERIFY_X509_STRICT): key identifiers required.
        .add_extension(x509.SubjectKeyIdentifier.from_public_key(public_key), critical=False)
        .add_extension(
            x509.AuthorityKeyIdentifier.from_issuer_public_key(signing_key.public_key()), critical=False)
    )
    if ca:
        builder = builder.add_extension(
            x509.KeyUsage(
                digital_signature=True, key_cert_sign=True, crl_sign=True,
                content_commitment=False, key_encipherment=False, data_encipherment=False,
                key_agreement=False, encipher_only=False, decipher_only=False,
            ),
            critical=True,
        )
    if alternative_names:
        builder = builder.add_extension(x509.SubjectAlternativeName(alternative_names), critical=False)
    return builder.sign(signing_key, hashes.SHA256())


@pytest.fixture(scope="module")
def pki(tmp_path_factory):
    """A test CA and one leaf for the name ``localhost`` only (no IP), so a
    connection that names 127.0.0.1 fails verification."""
    directory = tmp_path_factory.mktemp("pki")
    ca_key = ec.generate_private_key(ec.SECP384R1())
    ca = _certificate("artio test ca", "artio test ca", ca_key.public_key(), ca_key, ca=True)
    leaf_key = ec.generate_private_key(ec.SECP384R1())
    leaf = _certificate(
        "localhost", "artio test ca", leaf_key.public_key(), ca_key, [x509.DNSName("localhost")])
    ca_path = directory / "ca.pem"
    ca_path.write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    cert_path = directory / "leaf.pem"
    cert_path.write_bytes(leaf.public_bytes(serialization.Encoding.PEM))
    key_path = directory / "leaf.key"
    key_path.write_bytes(leaf_key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    return {"ca": str(ca_path), "cert": str(cert_path), "key": str(key_path)}


def _server_context(pki):
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(pki["cert"], pki["key"])
    return context


@pytest.fixture
def trust_test_ca(pki, monkeypatch):
    # Still the default context (chain and hostname verified), trusting the test CA.
    monkeypatch.setattr(
        own_link, "_tls_context", lambda: ssl.create_default_context(cafile=pki["ca"]))


@pytest.fixture(autouse=True)
def no_proxy_environment(monkeypatch):
    for variable in ("HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "NO_PROXY", "no_proxy",
                     "ALL_PROXY", "all_proxy"):
        monkeypatch.delenv(variable, raising=False)


# -- servers ----------------------------------------------------------------------

class _Destination(http.server.BaseHTTPRequestHandler):
    status = 200
    location = ""

    def do_POST(self):  # noqa: N802 - http.server API
        length = int(self.headers.get("Content-Length", "0"))
        self.server.requests.append((self.path, dict(self.headers), self.rfile.read(length)))
        self.send_response(self.status)
        if self.location:
            self.send_header("Location", self.location)
        body = json.dumps({"run_id": "r1", "dispatch_id": "d1"}).encode()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


def _https_destination(pki, status=200, location=""):
    handler = type("Handler", (_Destination,), {"status": status, "location": location})
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.socket = _server_context(pki).wrap_socket(server.socket, server_side=True)
    server.requests = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class _ConnectProxy(socketserver.BaseRequestHandler):
    """A CONNECT proxy: records each tunnel request, dials 127.0.0.1 at the
    requested port whatever the name, and relays bytes both ways."""

    def handle(self):
        client = self.request
        head = b""
        while b"\r\n\r\n" not in head:
            chunk = client.recv(1)
            if not chunk:
                return
            head += chunk
        lines = head.decode("latin-1").split("\r\n")
        method, target, _ = lines[0].split(" ", 2)
        headers = dict(line.split(": ", 1) for line in lines[1:] if ": " in line)
        self.server.tunnels.append((method, target, headers))
        if method != "CONNECT":
            client.sendall(b"HTTP/1.1 405 Method Not Allowed\r\n\r\n")
            return
        port = int(target.rsplit(":", 1)[1])
        upstream = socket.create_connection(("127.0.0.1", port))
        client.sendall(b"HTTP/1.1 200 Connection established\r\n\r\n")
        try:
            self._relay(client, upstream)
        finally:
            upstream.close()

    @staticmethod
    def _relay(client, upstream):
        while True:
            ready = [client] if isinstance(client, ssl.SSLSocket) and client.pending() else []
            if not ready:
                ready, _, _ = select.select([client, upstream], [], [], 5)
                if not ready:
                    return
            for source in ready:
                destination = upstream if source is client else client
                try:
                    data = source.recv(65536)
                except (ssl.SSLError, OSError):
                    return
                if not data:
                    return
                destination.sendall(data)


class _ProxyServer(socketserver.ThreadingTCPServer):
    daemon_threads = True
    allow_reuse_address = True
    tls_context = None

    def get_request(self):
        sock, address = super().get_request()
        if self.tls_context is not None:
            sock = self.tls_context.wrap_socket(sock, server_side=True)
        return sock, address


def _proxy(pki=None):
    server = _ProxyServer(("127.0.0.1", 0), _ConnectProxy)
    if pki is not None:
        server.tls_context = _server_context(pki)
    server.tunnels = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _port(server):
    return server.server_address[1]


def _proxy_url(proxy, scheme="http", host="127.0.0.1", credentials=True):
    auth = "{}:{}@".format(PROXY_USER, PROXY_SECRET) if credentials else ""
    return "{}://{}{}:{}".format(scheme, auth, host, _port(proxy))


# -- delivery through the proxy ---------------------------------------------------------

def test_delivery_goes_through_the_connect_proxy_with_tls_to_the_destination(
    pki, trust_test_ca, monkeypatch
) -> None:
    destination = _https_destination(pki)
    proxy = _proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", _proxy_url(proxy))
        route = "https://localhost:{}/hook".format(_port(destination))
        WebhookNotificationTransport({"ops": route}).send(NOTIFICATION)
        assert len(proxy.tunnels) == 1
        method, target, headers = proxy.tunnels[0]
        assert (method, target) == ("CONNECT", "localhost:{}".format(_port(destination)))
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
    # The certificate names localhost. Through the proxy (itself reached as
    # localhost) a destination named 127.0.0.1 must fail verification.
    destination = _https_destination(pki)
    proxy = _proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", _proxy_url(proxy, host="localhost"))
        route = "https://127.0.0.1:{}/hook".format(_port(destination))
        with pytest.raises(OSError) as raised:
            WebhookNotificationTransport({"ops": route}).send(NOTIFICATION)
        assert "CERTIFICATE_VERIFY_FAILED" in str(raised.value) or isinstance(
            getattr(raised.value, "reason", None), ssl.SSLCertVerificationError)
        assert len(proxy.tunnels) == 1
        assert destination.requests == []
    finally:
        proxy.shutdown()
        destination.shutdown()


def test_an_https_proxy_carries_tls_inside_tls_verified_at_both_ends(
    pki, trust_test_ca, monkeypatch
) -> None:
    destination = _https_destination(pki)
    proxy = _proxy(pki)
    try:
        monkeypatch.setenv("https_proxy", _proxy_url(proxy, scheme="https", host="localhost"))
        route = "https://localhost:{}/hook".format(_port(destination))
        WebhookNotificationTransport({"ops": route}).send(NOTIFICATION)
        assert proxy.tunnels[0][1] == "localhost:{}".format(_port(destination))
        assert destination.requests[0][0] == "/hook"
    finally:
        proxy.shutdown()
        destination.shutdown()


def test_no_proxy_sends_the_named_destination_direct(pki, trust_test_ca, monkeypatch) -> None:
    destination = _https_destination(pki)
    proxy = _proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", _proxy_url(proxy))
        monkeypatch.setenv("NO_PROXY", "internal.example.test, localhost")
        route = "https://localhost:{}/hook".format(_port(destination))
        transport = WebhookNotificationTransport({"ops": route})
        assert transport.egress_proxy_for(NOTIFICATION) is None
        transport.send(NOTIFICATION)
        assert proxy.tunnels == []
        assert len(destination.requests) == 1
    finally:
        proxy.shutdown()
        destination.shutdown()


def test_http_proxy_is_ignored_for_https_own_links(pki, trust_test_ca, monkeypatch) -> None:
    destination = _https_destination(pki)
    proxy = _proxy()
    try:
        monkeypatch.setenv("HTTP_PROXY", _proxy_url(proxy))
        monkeypatch.setenv("http_proxy", _proxy_url(proxy))
        route = "https://localhost:{}/hook".format(_port(destination))
        WebhookNotificationTransport({"ops": route}).send(NOTIFICATION)
        assert proxy.tunnels == []
        assert len(destination.requests) == 1
    finally:
        proxy.shutdown()
        destination.shutdown()


@pytest.mark.parametrize("entries, host, port, bypassed", [
    ("*", "hooks.slack.com", 443, True),
    ("slack.com", "hooks.slack.com", 443, True),
    (".slack.com", "hooks.slack.com", 443, True),
    ("*.slack.com", "hooks.slack.com", 443, True),
    ("slack.com", "notslack.com", 443, False),
    ("hooks.slack.com:8443", "hooks.slack.com", 443, False),
    ("hooks.slack.com:443", "hooks.slack.com", 443, True),
    ("10.0.0.0/8", "10.1.2.3", 443, True),
    ("10.0.0.0/8", "11.1.2.3", 443, False),
    ("[::1]:443", "::1", 443, True),
    ("", "hooks.slack.com", 443, False),
])
def test_no_proxy_entries(entries, host, port, bypassed) -> None:
    proxy = own_link.egress_proxy({"HTTPS_PROXY": "http://proxy.example.test:3128", "NO_PROXY": entries})
    assert proxy.bypassed(host, port) is bypassed


# -- configuration ----------------------------------------------------------------

MALFORMED_PROXIES = [
    "proxy.example.test:3128",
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
    proxy = own_link.egress_proxy({"HTTPS_PROXY": "https://proxy.example.test"})
    assert (proxy.scheme, proxy.host, proxy.port, proxy.redacted) == (
        "https", "proxy.example.test", 443, "proxy.example.test:443")
    assert own_link.egress_proxy({"HTTPS_PROXY": "  "}) is None


def test_the_startup_warning_names_the_redacted_proxy_and_says_it_cannot_be_checked(caplog, monkeypatch) -> None:
    monkeypatch.setenv("HTTPS_PROXY", "http://{}:{}@proxy.example.test:3128".format(PROXY_USER, PROXY_SECRET))
    with caplog.at_level(logging.WARNING, logger=own_link.LOGGER.name):
        WebhookNotificationTransport({"ops": "https://hooks.example.test/artio"})
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "proxy.example.test:3128" in warnings[0]
    assert "cannot be checked by Orchestra" in warnings[0]
    assert PROXY_SECRET not in caplog.text
    assert PROXY_USER not in caplog.text
    assert PROXY_SECRET not in repr(own_link.egress_proxy())


# -- every other rule still holds through a proxy ---------------------------------------

@pytest.mark.parametrize("address", ["169.254.169.254", "fd00:ec2::254", "::ffff:169.254.169.254"])
def test_a_destination_resolving_to_metadata_is_refused_with_a_proxy_set(address, monkeypatch) -> None:
    proxy = _proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", _proxy_url(proxy))
        family = socket.AF_INET6 if ":" in address else socket.AF_INET
        sockaddr = (address, 443, 0, 0) if family == socket.AF_INET6 else (address, 443)
        real_getaddrinfo = socket.getaddrinfo

        def getaddrinfo(host, port, *args, **kwargs):
            if host == "hooks.example.test":
                return [(family, socket.SOCK_STREAM, 6, "", sockaddr)]
            return real_getaddrinfo(host, port, *args, **kwargs)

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
    proxy = _proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", _proxy_url(proxy))
        with pytest.raises(ValueError):
            WebhookNotificationTransport({"ops": route}).send(NOTIFICATION)
        assert proxy.tunnels == []
    finally:
        proxy.shutdown()


def test_a_redirect_is_refused_through_the_proxy(pki, trust_test_ca, monkeypatch) -> None:
    target = _https_destination(pki)
    source = _https_destination(pki, 302, "https://localhost:{}/elsewhere".format(_port(target)))
    proxy = _proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", _proxy_url(proxy))
        route = {
            "type": "pagerduty",
            "url": "https://localhost:{}/v2/enqueue".format(_port(source)),
            "routing_key": "route-key",
        }
        with pytest.raises(OSError, match="redirect"):
            WebhookNotificationTransport({"ops": route}).send(NOTIFICATION)
        assert len(source.requests) == 1
        assert target.requests == []
        assert [tunnel[1] for tunnel in proxy.tunnels] == ["localhost:{}".format(_port(source))]
    finally:
        proxy.shutdown()
        source.shutdown()
        target.shutdown()


# -- recorded on each delivery ------------------------------------------------------

def test_each_delivery_attempt_records_the_redacted_proxy(
    postgres_dsn, pki, trust_test_ca, monkeypatch
) -> None:
    destination = _https_destination(pki)
    direct_destination = _https_destination(pki)
    proxy = _proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", _proxy_url(proxy))
        monkeypatch.setenv("NO_PROXY", "localhost:{}".format(_port(direct_destination)))
        outbox = PostgresNotificationOutbox(postgres_dsn)
        outbox.enqueue(Notification("sent-1", "finance", "ops", "A", "A", AT))
        outbox.enqueue(Notification("failed-1", "finance", "down", "B", "B", AT + dt.timedelta(seconds=1)))
        outbox.enqueue(Notification("direct-1", "finance", "direct", "C", "C", AT + dt.timedelta(seconds=2)))
        transport = WebhookNotificationTransport({
            "ops": "https://localhost:{}/hook".format(_port(destination)),
            # Nothing listens there: the proxy cannot open the tunnel.
            "down": "https://localhost:1/hook",
            "direct": "https://localhost:{}/hook".format(_port(direct_destination)),
        })
        result = NotificationDeliveryWorker(outbox, transport).run_once(AT + dt.timedelta(minutes=1))
        assert result.attempted == 3
        redacted = "127.0.0.1:{}".format(_port(proxy))
        sent = outbox.get("sent-1")
        assert (sent.status, sent.via_proxy, sent.proxy) == ("SENT", True, redacted)
        failed = outbox.get("failed-1")
        assert (failed.status, failed.via_proxy, failed.proxy) == ("PENDING", True, redacted)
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
    assert "egress proxy proxy.example.test:3128" in err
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
    master = _https_destination(pki, 202)
    proxy = _proxy()
    try:
        monkeypatch.setenv("HTTPS_PROXY", _proxy_url(proxy))
        result = evidence_cli.submit(
            "https://localhost:{}".format(_port(master)), "finance", "r1", {"bundle": {}}, token="t0ken")
        assert result["dispatch_id"] == "d1"
        assert master.requests[0][1]["Authorization"] == "Bearer t0ken"
        # The bearer token travelled inside the tunnel; the proxy never saw it.
        assert all("Authorization" not in headers for _, _, headers in proxy.tunnels)
    finally:
        proxy.shutdown()
        master.shutdown()
