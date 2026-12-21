"""HTTP clients for Artio's own links: links that carry an Artio-held credential.

A notification route carries a Slack webhook path, a PagerDuty routing key or
a provider token; the evidence CLI carries a bearer token for the Master. Both
follow one rule (``require_own_link_url``):

* https, with the certificate and hostname verified (the default context);
* plain http only to a literal loopback address (127.0.0.0/8, ::1), and only
  with ARTIO_ALLOW_LOOPBACK_HTTP=1 (development; logged loudly);
* no credentials in the URL (``user:password@``);
* redirects are refused, so a credential is never replayed to another place.

On a direct connection ``own_link_opener`` also checks the address it actually
connects to, after DNS resolution, so a name that resolves (or re-resolves) to
a link-local or cloud metadata address is refused at connect time, not only
when the URL is read.

An egress proxy is the customer's infrastructure, so it is honoured, not
refused: ``https_proxy``/``HTTPS_PROXY`` (an ``http://`` or ``https://`` proxy
URL; credentials in it are allowed and never logged or recorded), with
``no_proxy``/``NO_PROXY`` naming destinations reached directly. ``HTTP_PROXY``
is ignored: an own link is https, and plain http to loopback is never proxied.
Through a proxy the link is a CONNECT tunnel and TLS stays end to end, the
certificate and hostname verified against the destination, never the proxy.
The destination name is still resolved here and refused if any address is
link-local or metadata. The address actually connected to is the proxy's
choice and cannot be checked; ``warn_egress_proxy`` says so loudly, and each
notification delivery records that it went via the proxy.
"""

import base64
import http.client
import io
import ipaddress
import json
import logging
import os
import socket
import ssl
import urllib.request
from dataclasses import dataclass, field
from functools import partial
from typing import Mapping, Optional, Tuple
from urllib.parse import unquote, urlsplit

from artio_orchestra_identity.oidc_issuer import is_loopback_host, require_https_url

LOGGER = logging.getLogger(__name__)

# Lower case first, as urllib and curl read them.
PROXY_VARIABLES = ("https_proxy", "HTTPS_PROXY")
NO_PROXY_VARIABLES = ("no_proxy", "NO_PROXY")

# Link-local (IPv4 and IPv6) holds every cloud's instance metadata service
# (169.254.169.254, fd00:ec2::254 on AWS's IPv6 endpoint, fe80::a9fe:a9fe).
_REFUSED_NETWORKS = (
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("fe80::/10"),
    ipaddress.ip_network("fd00:ec2::254/128"),
)

# A CONNECT response header block larger than this is not a proxy's answer.
_MAX_CONNECT_RESPONSE = 64 * 1024

# Host-local by definition: a proxy cannot reach them, and what is sent there
# (a metadata request, a service-account token) must not go to a proxy.
_ALWAYS_DIRECT_NAMES = frozenset({"localhost", "metadata.google.internal"})

# The proxy warnings already given in this process, by what uses the proxy.
_WARNED: set = set()


def refused_address(address: str) -> bool:
    """True for a link-local or cloud metadata address (an IPv4-mapped IPv6
    form included)."""
    try:
        ip = ipaddress.ip_address(address.split("%", 1)[0])
    except ValueError:
        return False
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        ip = ip.ipv4_mapped
    return any(ip in network for network in _REFUSED_NETWORKS if ip.version == network.version)


def require_own_link_url(
    url: str, name: str, environment: Optional[Mapping[str, str]] = None
) -> str:
    """Refuse a URL that breaks the own-link rule; the error names ``name``,
    never the URL (which may itself be a secret)."""
    parts = urlsplit(url)
    if parts.username is not None or parts.password is not None:
        raise ValueError("{} cannot carry credentials (user:password@) in the URL".format(name))
    require_https_url(url, name, environment, literal_loopback=True)
    host = parts.hostname or ""
    if refused_address(host):
        raise ValueError("{} points at a link-local or cloud metadata address".format(name))
    return url


class OwnLinkRefused(OSError):
    """A connection or redirect the own-link rule does not allow."""


# -- egress proxy ---------------------------------------------------------------

def _host_port(host: str, port: int) -> str:
    return "[{}]:{}".format(host, port) if ":" in host else "{}:{}".format(host, port)


@dataclass(frozen=True)
class EgressProxy:
    """The customer's egress proxy for own links. ``redacted`` (host:port) is
    the only form that is logged or recorded; the credentials never are."""

    scheme: str
    host: str
    port: int
    variable: str
    username: Optional[str] = field(default=None, repr=False)
    password: Optional[str] = field(default=None, repr=False)
    no_proxy: Tuple[str, ...] = ()

    @property
    def redacted(self) -> str:
        return _host_port(self.host, self.port)

    def proxy_authorization(self) -> Optional[str]:
        if self.username is None:
            return None
        pair = "{}:{}".format(self.username, self.password or "").encode("utf-8")
        return "Basic " + base64.b64encode(pair).decode("ascii")

    def bypassed(self, host: str, port: Optional[int] = None) -> bool:
        """True when NO_PROXY names ``host`` (exactly, as a parent domain, or
        an IP address or network holding it), optionally with its port."""
        host = host.strip("[]").lower().rstrip(".")
        try:
            address = ipaddress.ip_address(host)
        except ValueError:
            address = None
        for entry in self.no_proxy:
            if entry == "*":
                return True
            name, entry_port = entry, None
            if entry.startswith("["):
                name, _, rest = entry[1:].partition("]")
                if rest.startswith(":") and rest[1:].isdigit():
                    entry_port = int(rest[1:])
            elif entry.count(":") == 1:
                name, _, raw_port = entry.partition(":")
                if raw_port.isdigit():
                    entry_port = int(raw_port)
                else:
                    name = entry
            if entry_port is not None and port is not None and entry_port != port:
                continue
            if address is not None:
                try:
                    if address in ipaddress.ip_network(name, strict=False):
                        return True
                except ValueError:
                    pass
                continue
            name = name.lstrip("*").lstrip(".").rstrip(".")
            if name and (host == name or host.endswith("." + name)):
                return True
        return False


def _first_set(values: Mapping[str, str], names: Tuple[str, ...]) -> Tuple[str, str]:
    for name in names:
        value = values.get(name, "").strip()
        if value:
            return name, value
    return "", ""


def egress_proxy(environment: Optional[Mapping[str, str]] = None) -> Optional[EgressProxy]:
    """The egress proxy from HTTPS_PROXY/https_proxy, or None. A malformed
    value is a configuration error naming the variable, never the value (it
    may carry the proxy's password)."""
    values = os.environ if environment is None else environment
    variable, raw = _first_set(values, PROXY_VARIABLES)
    if not raw:
        return None
    problem = "{} must be an http:// or https:// proxy URL: scheme://[user:password@]host[:port]".format(variable)
    parts = urlsplit(raw)
    if parts.scheme.lower() not in ("http", "https") or not parts.hostname:
        raise ValueError(problem)
    try:
        port = parts.port
    except ValueError:
        raise ValueError("{} has an invalid port".format(variable)) from None
    if parts.path not in ("", "/") or parts.query or parts.fragment:
        raise ValueError("{}: a proxy URL has no path, query or fragment".format(variable))
    scheme = parts.scheme.lower()
    _, no_proxy = _first_set(values, NO_PROXY_VARIABLES)
    entries = tuple(
        entry.strip().lower()
        for entry in no_proxy.replace(" ", ",").split(",")
        if entry.strip()
    )
    return EgressProxy(
        scheme=scheme,
        host=parts.hostname,
        port=port or (443 if scheme == "https" else 80),
        variable=variable,
        username=unquote(parts.username) if parts.username is not None else None,
        password=unquote(parts.password) if parts.password is not None else None,
        no_proxy=entries,
    )


def always_direct(host: str, environment: Optional[Mapping[str, str]] = None) -> bool:
    """Hosts never sent through a proxy, whatever HTTPS_PROXY says: loopback,
    link-local and metadata addresses and names, and the in-cluster
    Kubernetes API (KUBERNETES_SERVICE_HOST)."""
    values = os.environ if environment is None else environment
    host = host.strip("[]").lower().rstrip(".")
    if host in _ALWAYS_DIRECT_NAMES or host.endswith(".localhost"):
        return True
    if is_loopback_host(host, literal=True) or refused_address(host):
        return True
    kubernetes = values.get("KUBERNETES_SERVICE_HOST", "").strip().strip("[]").lower()
    return bool(kubernetes) and host == kubernetes


def proxy_for_url(url: str, environment: Optional[Mapping[str, str]] = None) -> Optional[EgressProxy]:
    """The proxy an own link to ``url`` goes through, or None for a direct
    connection (no proxy set, NO_PROXY names the host, a host that is always
    direct, or plain http)."""
    proxy = egress_proxy(environment)
    if proxy is None:
        return None
    parts = urlsplit(url)
    if parts.scheme != "https" or not parts.hostname:
        return None
    if always_direct(parts.hostname, environment) or proxy.bypassed(parts.hostname, parts.port or 443):
        return None
    return proxy


def egress_proxy_warning(proxy: EgressProxy, user: str) -> str:
    """The warning text: the proxy redacted (host:port), NO_PROXY, and what
    cannot be checked."""
    return (
        "EGRESS PROXY IN USE: {} connects through the proxy {} (from {}; NO_PROXY: {}). The "
        "address actually connected to is chosen by the proxy and cannot be checked by "
        "Orchestra. TLS is still end to end and verified against the destination, redirects "
        "are refused, and destination names are still resolved here and refused if they point "
        "at a link-local or metadata address; loopback, metadata and the Kubernetes API are "
        "always reached directly. The proxy is recorded on each record that used it.".format(
            user, proxy.redacted, proxy.variable, ",".join(proxy.no_proxy) or "(none)")
    )


def warn_egress_proxy(proxy: EgressProxy, user: str) -> None:
    """The loud startup warning, once per process for each ``user``."""
    if user in _WARNED:
        return
    _WARNED.add(user)
    LOGGER.warning("%s", egress_proxy_warning(proxy, user))


# The outcome attribute that records a run's egress proxy (redacted host:port).
EGRESS_PROXY_ATTRIBUTE = "artio_orchestra_egress_proxy"
_MAXIMUM_RECORDED_PROXY = 300


def with_egress_proxy_attribute(payload: bytes, proxy: Optional[str]) -> bytes:
    """Outcome extra attributes with the run's egress proxy recorded. A JSON
    object gains the key; anything else is kept as the producer's own
    attributes (base64), as the governance collector keeps them."""
    if not proxy:
        return payload
    document = None
    if payload:
        try:
            document = json.loads(payload)
        except (UnicodeDecodeError, json.JSONDecodeError):
            document = None
    if not isinstance(document, dict):
        document = {}
        if payload:
            document["producer_extra_attributes_base64"] = base64.b64encode(payload).decode("ascii")
    document[EGRESS_PROXY_ATTRIBUTE] = proxy
    return json.dumps(document, separators=(",", ":"), sort_keys=True).encode("utf-8")


def egress_proxy_attribute(document: Mapping[str, object]) -> Optional[str]:
    """The recorded egress proxy in parsed outcome attributes, or None."""
    value = document.get(EGRESS_PROXY_ATTRIBUTE)
    if isinstance(value, str) and value and len(value) <= _MAXIMUM_RECORDED_PROXY:
        return value
    return None


# -- connections ------------------------------------------------------------------

def _tls_context() -> ssl.SSLContext:
    # The default context: certificate chain and hostname verified.
    return ssl.create_default_context()


def _refuse_metadata_resolution(host: str, port: int) -> None:
    """Resolve ``host`` here and refuse it if any address is link-local or
    metadata. A name that does not resolve here is the proxy's to resolve."""
    try:
        infos = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
    except socket.gaierror:
        return
    for info in infos:
        if refused_address(info[4][0]):
            raise OwnLinkRefused(
                "{} resolves to a link-local or cloud metadata address; refused".format(host))


def _guarded_create_connection(scheme: str):
    def create_connection(
        address: Tuple[str, int],
        timeout=socket._GLOBAL_DEFAULT_TIMEOUT,
        source_address=None,
        **_ignored,
    ) -> socket.socket:
        host, port = address
        infos = socket.getaddrinfo(host, port, 0, socket.SOCK_STREAM)
        if not infos:
            raise OwnLinkRefused("{} resolves to no address".format(host))
        for info in infos:
            if refused_address(info[4][0]):
                raise OwnLinkRefused(
                    "{} resolves to a link-local or cloud metadata address; refused".format(host))
            if scheme == "http" and not is_loopback_host(info[4][0], literal=True):
                raise OwnLinkRefused(
                    "plain http to {} resolves to a non-loopback address; refused".format(host))
        last_error: Optional[OSError] = None
        for family, kind, protocol, _, sockaddr in infos:
            sock = socket.socket(family, kind, protocol)
            try:
                if timeout is not socket._GLOBAL_DEFAULT_TIMEOUT:
                    sock.settimeout(timeout)
                if source_address:
                    sock.bind(source_address)
                sock.connect(sockaddr)
                # The address actually connected to, checked again.
                peer = sock.getpeername()[0]
                if refused_address(peer) or (
                    scheme == "http" and not is_loopback_host(peer, literal=True)
                ):
                    raise OwnLinkRefused("connected to a refused address; closed")
                return sock
            except OwnLinkRefused:
                sock.close()
                raise
            except OSError as error:
                sock.close()
                last_error = error
        raise last_error if last_error else OwnLinkRefused("no address could be connected")

    return create_connection


class _TunnelledTLS:
    """TLS to the destination inside TLS to an https proxy: the inner session
    runs over memory BIOs, its bytes carried by the outer socket. Offers what
    http.client uses of a socket."""

    def __init__(self, outer: ssl.SSLSocket, context: ssl.SSLContext, server_hostname: str) -> None:
        self._outer = outer
        self._incoming = ssl.MemoryBIO()
        self._outgoing = ssl.MemoryBIO()
        self._tls = context.wrap_bio(self._incoming, self._outgoing, server_hostname=server_hostname)
        self._io(self._tls.do_handshake)

    def _flush(self) -> None:
        data = self._outgoing.read()
        if data:
            self._outer.sendall(data)

    def _io(self, operation, *args):
        while True:
            try:
                result = operation(*args)
            except ssl.SSLWantReadError:
                self._flush()
                data = self._outer.recv(65536)
                if data:
                    self._incoming.write(data)
                else:
                    self._incoming.write_eof()
                continue
            self._flush()
            return result

    def recv_into(self, buffer, nbytes: int = 0) -> int:
        try:
            data = self._io(self._tls.read, nbytes or len(buffer))
        except (ssl.SSLZeroReturnError, ssl.SSLEOFError):
            return 0
        buffer[:len(data)] = data
        return len(data)

    def recv(self, size: int) -> bytes:
        buffer = bytearray(size)
        return bytes(buffer[:self.recv_into(buffer)])

    def send(self, data) -> int:
        return self._io(self._tls.write, data)

    def sendall(self, data) -> None:
        view = memoryview(data)
        while view:
            view = view[self.send(view):]

    def makefile(self, mode: str = "rb", *args, **kwargs):
        return io.BufferedReader(_TunnelReader(self))

    def getpeercert(self, binary_form: bool = False):
        return self._tls.getpeercert(binary_form)

    def settimeout(self, value) -> None:
        self._outer.settimeout(value)

    def close(self) -> None:
        self._outer.close()


class _TunnelReader(io.RawIOBase):
    def __init__(self, tunnel: _TunnelledTLS) -> None:
        self._tunnel = tunnel

    def readable(self) -> bool:
        return True

    def readinto(self, buffer) -> int:
        return self._tunnel.recv_into(buffer)


def _read_connect_status(sock) -> int:
    response = b""
    while b"\r\n\r\n" not in response:
        chunk = sock.recv(1)
        if not chunk:
            raise OSError("the egress proxy closed the connection before answering CONNECT")
        response += chunk
        if len(response) > _MAX_CONNECT_RESPONSE:
            raise OSError("the egress proxy's CONNECT answer is too large")
    status_line = response.split(b"\r\n", 1)[0].decode("latin-1")
    parts = status_line.split(" ", 2)
    if len(parts) < 2 or not parts[0].startswith("HTTP/") or not parts[1].isdigit():
        raise OSError("the egress proxy's CONNECT answer is not HTTP")
    return int(parts[1])


def open_tunnel(proxy: EgressProxy, host: str, port: int, timeout, context: ssl.SSLContext):
    """A TLS connection to ``host:port`` through ``proxy`` (CONNECT), verified
    against ``host``. The proxy's address is the customer's choice and is not
    checked; the destination's name still is."""
    _refuse_metadata_resolution(host, port)
    sock = socket.create_connection((proxy.host, proxy.port), timeout)
    try:
        if proxy.scheme == "https":
            # TLS to the proxy, verified against the proxy's own name.
            sock = _tls_context().wrap_socket(sock, server_hostname=proxy.host)
        target = _host_port(host.encode("idna").decode("ascii") if not host.isascii() else host, port)
        lines = ["CONNECT {} HTTP/1.1".format(target), "Host: {}".format(target)]
        authorization = proxy.proxy_authorization()
        if authorization:
            lines.append("Proxy-Authorization: {}".format(authorization))
        sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("utf-8"))
        status = _read_connect_status(sock)
        if status != 200:
            raise OSError("the egress proxy {} refused the tunnel (HTTP {})".format(proxy.redacted, status))
        if isinstance(sock, ssl.SSLSocket):
            return _TunnelledTLS(sock, context, host)
        return context.wrap_socket(sock, server_hostname=host)
    except BaseException:
        sock.close()
        raise


class _HTTPConnection(http.client.HTTPConnection):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._create_connection = _guarded_create_connection("http")


class _HTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._create_connection = _guarded_create_connection("https")


class _ProxiedHTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, *args, proxy: EgressProxy, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._egress_proxy = proxy

    def connect(self) -> None:
        self.sock = open_tunnel(self._egress_proxy, self.host, self.port, self.timeout, self._context)


class _HTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req):
        return self.do_open(_HTTPConnection, req)


class _HTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self, environment: Optional[Mapping[str, str]] = None) -> None:
        super().__init__(context=_tls_context())
        self._environment = environment

    def https_open(self, req):
        proxy = proxy_for_url(req.full_url, self._environment)
        if proxy is not None:
            return self.do_open(partial(_ProxiedHTTPSConnection, proxy=proxy), req, context=self._context)
        return self.do_open(_HTTPSConnection, req, context=self._context)


class _RefuseRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        fp.close()
        raise OwnLinkRefused(
            "redirect ({}) refused: an own link is never followed elsewhere".format(code))


def own_link_opener(environment: Optional[Mapping[str, str]] = None) -> urllib.request.OpenerDirector:
    """An opener for own links: no redirects; https through the customer's
    HTTPS_PROXY (CONNECT, TLS verified against the destination) unless
    NO_PROXY names the host; otherwise direct, with the connected address
    checked after resolution. urllib's own environment proxy handling is off."""
    return urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        _HTTPHandler(),
        _HTTPSHandler(environment),
        _RefuseRedirect(),
    )


def open_own_link(request: urllib.request.Request, timeout: float):
    """Open ``request`` (already checked with require_own_link_url) under the
    own-link rule."""
    return own_link_opener().open(request, timeout=timeout)  # nosec B310 -- scheme and host checked by require_own_link_url, address checked at connect  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
