"""HTTP clients for Artio's own links: links that carry an Artio-held credential.

A notification route carries a Slack webhook path, a PagerDuty routing key or
a provider token; the evidence CLI carries a bearer token for the Master. Both
follow one rule (``require_own_link_url``):

* https, with the certificate and hostname verified (the default context);
* plain http only to a literal loopback address (127.0.0.0/8, ::1), and only
  with ARTIO_ALLOW_LOOPBACK_HTTP=1 (development; logged loudly);
* no credentials in the URL (``user:password@``);
* redirects are refused, so a credential is never replayed to another place.

``own_link_opener`` also checks the address it actually connects to, after
DNS resolution, so a name that resolves (or re-resolves) to a link-local or
cloud metadata address is refused at connect time, not only when the URL is
read. It connects directly: environment proxies are not used, since a proxy
would make the address dialled the proxy's, not the destination's.
"""

import http.client
import ipaddress
import socket
import ssl
import urllib.request
from typing import Mapping, Optional, Tuple
from urllib.parse import urlsplit

from artio_orchestra_identity.oidc_issuer import is_loopback_host, require_https_url

# Link-local (IPv4 and IPv6) holds every cloud's instance metadata service
# (169.254.169.254, fd00:ec2::254 on AWS's IPv6 endpoint, fe80::a9fe:a9fe).
_REFUSED_NETWORKS = (
    ipaddress.ip_network("169.254.0.0/16"),
    ipaddress.ip_network("fe80::/10"),
    ipaddress.ip_network("fd00:ec2::254/128"),
)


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


class _HTTPConnection(http.client.HTTPConnection):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._create_connection = _guarded_create_connection("http")


class _HTTPSConnection(http.client.HTTPSConnection):
    def __init__(self, *args, **kwargs) -> None:
        super().__init__(*args, **kwargs)
        self._create_connection = _guarded_create_connection("https")


class _HTTPHandler(urllib.request.HTTPHandler):
    def http_open(self, req):
        return self.do_open(_HTTPConnection, req)


class _HTTPSHandler(urllib.request.HTTPSHandler):
    def __init__(self) -> None:
        # The default context: certificate chain and hostname verified.
        super().__init__(context=ssl.create_default_context())

    def https_open(self, req):
        return self.do_open(_HTTPSConnection, req, context=self._context)


class _RefuseRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        fp.close()
        raise OwnLinkRefused(
            "redirect ({}) refused: an own link is never followed elsewhere".format(code))


def own_link_opener() -> urllib.request.OpenerDirector:
    """An opener for own links: no environment proxies, no redirects, and the
    connected address checked after resolution."""
    return urllib.request.build_opener(
        urllib.request.ProxyHandler({}),
        _HTTPHandler(),
        _HTTPSHandler(),
        _RefuseRedirect(),
    )


def open_own_link(request: urllib.request.Request, timeout: float):
    """Open ``request`` (already checked with require_own_link_url) under the
    own-link rule."""
    return own_link_opener().open(request, timeout=timeout)  # nosec B310 -- scheme and host checked by require_own_link_url, address checked at connect  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
