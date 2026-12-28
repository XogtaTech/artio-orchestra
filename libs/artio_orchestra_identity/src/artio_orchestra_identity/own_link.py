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
refused: ``HTTPS_PROXY``, ``HTTP_PROXY`` and ``NO_PROXY`` (or their lower-case
forms), read by the estate's one proxy rule (``egressproxy``, artio-ingest's
docs/PROXY.md, tested against its shared vectors). An own link is https, so
it uses ``HTTPS_PROXY``; plain http to loopback is always direct. The proxy is
an ``http://`` URL (credentials in it are allowed and never logged or
recorded); another scheme is refused at startup, naming the variable.
Through a proxy the link is a CONNECT tunnel and TLS stays end to end, the
certificate and hostname verified against the destination, never the proxy.
The destination name is still resolved here and refused if any address is
link-local or metadata. The address actually connected to is the proxy's
choice and cannot be checked; ``warn_egress_proxy`` says so loudly, and each
notification delivery records that it went via the proxy.
"""

import base64
import http.client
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

from artio_orchestra_identity import egressproxy
from artio_orchestra_identity.oidc_issuer import is_loopback_host, require_https_url

LOGGER = logging.getLogger(__name__)

# Link-local (IPv4 and IPv6) holds every cloud's instance metadata service
# (169.254.169.254, fd00:ec2::254 on AWS's IPv6 endpoint, fe80::a9fe:a9fe).
_REFUSED_NETWORKS = (
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("fe80::/10"),
    ipaddress.ip_network("fd00:ec2::254/128"),
)

# A CONNECT response header block larger than this is not a proxy's answer.
_MAX_CONNECT_RESPONSE = 64 * 1024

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
    """The customer's egress proxy settings (egressproxy.ProxyConfig), or
    one proxy chosen from them for a destination (``proxy_for_url``).
    ``redacted`` (scheme://host:port, credentials as REDACTED) is the only
    form that is logged or recorded."""

    config: egressproxy.ProxyConfig = field(repr=False)
    # The proxy URL chosen for a destination; None for the settings as a whole.
    url: Optional[str] = field(default=None, repr=False)

    @property
    def _chosen(self) -> str:
        return self.url or self.config.https or self.config.http or ""

    @property
    def redacted(self) -> str:
        if self.url is not None:
            return egressproxy._redact(self.url)
        return self.config.redacted() or ""

    @property
    def variable(self) -> str:
        names = []
        if self.config.https and (self.url is None or self.url == self.config.https):
            names.append(self.config.https_variable)
        if self.config.http and (self.url is None or self.url == self.config.http):
            names.append(self.config.http_variable)
        return ", ".join(names)

    @property
    def no_proxy(self) -> Tuple[str, ...]:
        return tuple(e.strip() for e in self.config.no_proxy_raw.split(",") if e.strip())

    @property
    def scheme(self) -> str:
        return urlsplit(self._chosen).scheme

    @property
    def host(self) -> str:
        return urlsplit(self._chosen).hostname or ""

    @property
    def port(self) -> int:
        return int(egressproxy.canonical(self._chosen).rsplit(":", 1)[1])

    def proxy_authorization(self) -> Optional[str]:
        parts = urlsplit(self._chosen)
        if parts.username is None:
            return None
        pair = "{}:{}".format(unquote(parts.username), unquote(parts.password or "")).encode("utf-8")
        return "Basic " + base64.b64encode(pair).decode("ascii")

    def bypassed(self, host: str, port: Optional[int] = None) -> bool:
        """True when NO_PROXY names ``host`` on ``port`` (443 when None)."""
        return self.config.bypassed(host, str(port or 443))


def egress_proxy(environment: Optional[Mapping[str, str]] = None) -> Optional[EgressProxy]:
    """The egress proxy settings from HTTPS_PROXY, HTTP_PROXY and NO_PROXY
    (each upper case first), or None when no proxy is set. A variable that is
    not usable (artio-ingest docs/PROXY.md: a malformed value, a scheme other
    than http, both spellings set and different, a malformed NO_PROXY even
    without a proxy) is a configuration error naming the variable, never the
    value (it may carry the proxy's password)."""
    try:
        config = egressproxy.load(os.environ if environment is None else environment)
    except egressproxy.ProxyConfigError as error:
        raise ValueError(str(error)) from None
    if config.redacted() is None:
        return None
    return EgressProxy(config)


def always_direct(host: str, environment: Optional[Mapping[str, str]] = None) -> bool:
    """Hosts never sent through a proxy, whatever the variables say: loopback,
    link-local and metadata addresses and names, and the in-cluster
    Kubernetes API (KUBERNETES_SERVICE_HOST, kubernetes.default and
    kubernetes.default.svc with the names under it)."""
    values = os.environ if environment is None else environment
    return egressproxy.ProxyConfig(
        k8s_host=egressproxy._norm_host(values.get("KUBERNETES_SERVICE_HOST") or "")).always_direct(host)


def proxy_for_url(url: str, environment: Optional[Mapping[str, str]] = None) -> Optional[EgressProxy]:
    """The proxy an own link to ``url`` goes through, or None for a direct
    connection (no proxy for its scheme, NO_PROXY names it, or a host that is
    always direct)."""
    settings = egress_proxy(environment)
    if settings is None:
        return None
    chosen = settings.config.proxy_for(url)
    return None if chosen is None else EgressProxy(settings.config, chosen)


def egress_proxy_warning(proxy: EgressProxy, user: str) -> str:
    """The warning text: the proxy redacted (scheme://host:port), NO_PROXY, and what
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


# The outcome attribute that records a run's egress proxy (redacted scheme://host:port).
EGRESS_PROXY_ATTRIBUTE = "artio_orchestra_egress_proxy"
_MAXIMUM_RECORDED_PROXY = 300


def attributes_json(document: Mapping[str, object]) -> bytes:
    """Outcome extra attributes as they are sent. Text goes out as it is: with
    each letter outside ASCII written as an escape, an evidence bundle within
    its limit became three times as long, which Kafka does not take."""
    try:
        return json.dumps(document, separators=(",", ":"), sort_keys=True, ensure_ascii=False).encode("utf-8")
    except UnicodeEncodeError:  # half a character, which only an escape can say
        return json.dumps(document, separators=(",", ":"), sort_keys=True).encode("utf-8")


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
    return attributes_json(document)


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
        target = _host_port(host.encode("idna").decode("ascii") if not host.isascii() else host, port)
        lines = ["CONNECT {} HTTP/1.1".format(target), "Host: {}".format(target)]
        authorization = proxy.proxy_authorization()
        if authorization:
            lines.append("Proxy-Authorization: {}".format(authorization))
        sock.sendall(("\r\n".join(lines) + "\r\n\r\n").encode("utf-8"))
        status = _read_connect_status(sock)
        if status != 200:
            raise OSError("the egress proxy {} refused the tunnel (HTTP {})".format(proxy.redacted, status))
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
