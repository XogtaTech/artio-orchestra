"""Test doubles for egress-proxy tests: a throwaway CA, an https destination
and a CONNECT proxy (plain or TLS) that records each tunnel it opens.

The proxy dials 127.0.0.1 at the requested port whatever name the client
asked for, so destinations can carry names (``*.artio.test``) that resolve
nowhere but through the proxy.
"""

import datetime as dt
import http.server
import json
import select
import socket
import socketserver
import ssl
import threading
from pathlib import Path
from typing import Dict, Sequence

from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID

PROXY_USER = "proxy-user"
PROXY_SECRET = "pr0xy-s3cret"


def _name(common_name: str) -> x509.Name:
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


def make_pki(directory: Path, names: Sequence[str]) -> Dict[str, str]:
    """A test CA and one leaf certificate for ``names`` (DNS names only)."""
    ca_key = ec.generate_private_key(ec.SECP384R1())
    ca = _certificate("artio test ca", "artio test ca", ca_key.public_key(), ca_key, ca=True)
    leaf_key = ec.generate_private_key(ec.SECP384R1())
    leaf = _certificate(
        names[0], "artio test ca", leaf_key.public_key(), ca_key, [x509.DNSName(name) for name in names])
    paths = {"ca": directory / "ca.pem", "cert": directory / "leaf.pem", "key": directory / "leaf.key"}
    paths["ca"].write_bytes(ca.public_bytes(serialization.Encoding.PEM))
    paths["cert"].write_bytes(leaf.public_bytes(serialization.Encoding.PEM))
    paths["key"].write_bytes(leaf_key.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption()))
    return {name: str(path) for name, path in paths.items()}


def server_context(pki: Dict[str, str]) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(pki["cert"], pki["key"])
    return context


class _Destination(http.server.BaseHTTPRequestHandler):
    status = 200
    location = ""
    body = b""

    def _answer(self):
        length = int(self.headers.get("Content-Length", "0"))
        self.server.requests.append((self.path, dict(self.headers), self.rfile.read(length)))
        self.send_response(self.status)
        if self.location:
            self.send_header("Location", self.location)
        body = self.body or json.dumps({"run_id": "r1", "dispatch_id": "d1"}).encode()
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    do_POST = _answer  # noqa: N815 - http.server API
    do_GET = _answer  # noqa: N815 - http.server API

    def log_message(self, *args):
        pass


def https_destination(pki, status=200, location="", body=b""):
    handler = type("Handler", (_Destination,), {"status": status, "location": location, "body": body})
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    server.socket = server_context(pki).wrap_socket(server.socket, server_side=True)
    server.requests = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


class _ConnectProxy(socketserver.BaseRequestHandler):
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
        try:
            upstream = socket.create_connection(("127.0.0.1", port))
        except OSError:
            client.sendall(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
            return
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


def connect_proxy(pki=None):
    """A CONNECT proxy on 127.0.0.1; with ``pki``, it speaks TLS itself."""
    server = _ProxyServer(("127.0.0.1", 0), _ConnectProxy)
    if pki is not None:
        server.tls_context = server_context(pki)
    server.tunnels = []
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def port(server) -> int:
    return server.server_address[1]


def proxy_url(proxy, scheme="http", host="127.0.0.1", credentials=True) -> str:
    auth = "{}:{}@".format(PROXY_USER, PROXY_SECRET) if credentials else ""
    return "{}://{}{}:{}".format(scheme, auth, host, port(proxy))


PROXY_VARIABLES = (
    "HTTPS_PROXY", "https_proxy", "HTTP_PROXY", "http_proxy", "NO_PROXY", "no_proxy", "ALL_PROXY", "all_proxy",
)
