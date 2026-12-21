import base64
import hashlib
import hmac
import ipaddress
import json
import math
import time
import logging
import os
import threading
import urllib.parse
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Optional, Sequence

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa

from artio_orchestra_identity import egressproxy
from artio_orchestra_identity.oidc_issuer import require_https_url


LOGGER = logging.getLogger(__name__)


class AuthenticationError(ValueError):
    pass


ADMIN_ROLE_ENV = "ARTIO_ORCHESTRA_ADMIN_ROLE"
HEADER_TRUST_ENV = "ARTIO_ORCHESTRA_HEADER_TRUST"
TRUSTED_PROXIES_ENV = "ARTIO_ORCHESTRA_TRUSTED_PROXIES"
#: Set to 1 to let ARTIO_ORCHESTRA_TRUSTED_PROXIES name a /0 network, which
#: trusts every caller's identity headers. Refused without it.
TRUST_ANY_PROXY_ENV = "ARTIO_ORCHESTRA_TRUSTED_PROXIES_ALLOW_ANY"


def trusted_proxy_networks(raw: str) -> tuple:
    """The networks header mode accepts identity headers from.

    Header mode believes X-Artio-Orchestra-Operator-ID and its siblings as
    written, so they mean something only when they were written by a proxy
    that authenticated the caller first. Without a list of such proxies any
    caller who can reach the port is whoever it says, so header mode does not
    start without one. Entries are IP addresses or CIDR networks, separated by
    commas or whitespace; a single bad entry refuses the whole setting rather
    than silently trusting less (or more) than was meant.

    Parsing is strict: ``127.0.0.1/0`` has host bits set, and reading it
    leniently as ``0.0.0.0/0`` turned a typo into "trust everyone". An entry
    with host bits set is refused, and a /0 network is accepted only with
    ARTIO_ORCHESTRA_TRUSTED_PROXIES_ALLOW_ANY=1.
    """
    entries = [part for part in raw.replace(",", " ").split() if part]
    if not entries:
        raise ValueError(
            "ARTIO_ORCHESTRA_AUTH_MODE=header requires {} — the addresses or CIDR "
            "networks of the proxies that authenticate callers and set the "
            "X-Artio-Orchestra-* identity headers (for a single-user machine where "
            "the API binds loopback: 127.0.0.1/32,::1/128). Requests from any other "
            "address are refused. Or use ARTIO_ORCHESTRA_AUTH_MODE=jwt/jwks"
            .format(TRUSTED_PROXIES_ENV)
        )
    networks = []
    allow_any = os.environ.get(TRUST_ANY_PROXY_ENV, "").strip() == "1"
    for entry in entries:
        try:
            network = ipaddress.ip_network(entry, strict=True)
        except ValueError as error:
            if "host bits set" in str(error):
                raise ValueError(
                    "{} entry {!r} has host bits set; name the network itself (for example "
                    "{}): a lenient reading would trust more addresses than were written".format(
                        TRUSTED_PROXIES_ENV, entry, ipaddress.ip_network(entry, strict=False))
                ) from error
            raise ValueError(
                "{} entry {!r} is not an IP address or CIDR network".format(TRUSTED_PROXIES_ENV, entry)
            ) from error
        if network.prefixlen == 0 and not allow_any:
            raise ValueError(
                "{} entry {!r} trusts every address, so any caller who can reach the port "
                "chooses its own identity; set {}=1 to mean that".format(
                    TRUSTED_PROXIES_ENV, entry, TRUST_ANY_PROXY_ENV)
            )
        networks.append(network)
    return tuple(networks)


def peer_is_trusted(host: Optional[str], networks: Sequence) -> bool:
    """Whether the connecting peer's address is inside one of the networks.

    A peer that is not an IP address (no client at all, a Unix socket, a test
    harness's placeholder name) is never trusted.
    """
    if not host:
        return False
    try:
        address = ipaddress.ip_address(host)
    except ValueError:
        return False
    if isinstance(address, ipaddress.IPv6Address) and address.ipv4_mapped is not None:
        address = address.ipv4_mapped

    return any(address.version == network.version and address in network for network in networks)


def admin_role() -> str:
    """The role or group whose holders may change settings."""
    return os.environ.get(ADMIN_ROLE_ENV, "").strip()


def header_roles_trusted() -> bool:
    """Whether X-Artio-Orchestra-Operator-Roles may confer the administrator role.

    Header mode takes the operator and the project from headers the caller
    writes, and taking roles from one as well was defended here on the grounds
    that it is the same piece of trust. That was too quick.

    Identity in header mode is already forgeable, and what it bought a forger
    was the write role — which every caller has in that mode anyway. The
    administrator role is different: it is a boundary that did not exist
    before, and putting it on the same spoofable channel means a caller who
    can reach the port sets one header and repoints a production cluster.
    Header mode is also the default outside the Helm chart, so this is what a
    deployment gets by not choosing.

    So the header confers the administrator role only where somebody has said
    the header is trustworthy — meaning an ingress that strips it from the
    client and sets it from an authenticated identity. The write role is
    unaffected; only the new boundary needs the statement.
    """
    return os.environ.get(HEADER_TRUST_ENV, "").strip().lower() == "true"


def admin_channel_problem(auth_mode: str, issuer: str = "", audience: str = "") -> str:
    """Why the administrator role cannot be granted, or "" when it can.

    An administrator role is only as good as the channel that carries it, and
    each mode has a condition that makes its channel mean something. Refusing
    with the condition named is the same shape as every other refusal here:
    the strict reading costs a line of configuration, the lax one costs a
    production cluster.
    """
    if not admin_role():
        return "no administrator role is configured. Set {}".format(ADMIN_ROLE_ENV)
    if auth_mode == "header" and not header_roles_trusted():
        return (
            "roles arrive in a header the caller writes, so the administrator "
            "role is not granted from one. Put an ingress in front that strips "
            "X-Artio-Orchestra-Operator-Roles from the client and sets it from an "
            "authenticated identity, then set {}=true — or use "
            "ARTIO_ORCHESTRA_AUTH_MODE=jwt/jwks, where roles come from a signed token"
            .format(HEADER_TRUST_ENV)
        )
    if auth_mode in ("jwt", "jwks") and not (issuer and audience):
        return (
            "the administrator role is taken from a token claim, and with no "
            "issuer or audience configured any validly-signed token decides "
            "it. Set ARTIO_ORCHESTRA_OIDC_ISSUER and ARTIO_ORCHESTRA_OIDC_AUDIENCE"
        )

    return ""


@dataclass(frozen=True)
class Principal:
    subject: str
    projects: frozenset
    roles: frozenset
    claims: Mapping[str, Any]

    def can_access_project(self, project_id: str) -> bool:
        return project_id in self.projects or "*" in self.projects

    def can_mutate(self) -> bool:
        """Whether this principal may change anything at all.

        Holding the administrator role implies it. Without that, a deployment
        that put someone in the admin group and nothing else would find them
        refused with "authenticated operator with write role is required" —
        a message that sends an administrator looking for the wrong problem,
        on a request they are the most entitled person in the estate to make.
        An administrator who cannot write is not a coherent state.
        """
        return bool({"operator", "admin", "artio-orchestra:write"} & self.roles) or self.is_admin()

    def is_admin(self) -> bool:
        """True when this principal holds the configured administrator role.

        Artio Orchestra's settings are the environments jobs run in, the delegation
        grants that decide which identity an environment may assume, the
        resource pools that bound concurrency, and the business calendars that
        decide when every schedule in a project fires. Changing any of them
        changes the behaviour of jobs somebody else wrote, which is what marks
        them out from the jobs and schedules themselves.

        An unset ARTIO_ORCHESTRA_ADMIN_ROLE means nobody holds it, not everybody. That
        is the same reading artio-ingest-api takes of ARTIO_ADMIN_GROUP and for the
        same reason: the alternative would mean a deployment that
        authenticates every operator still lets each of them repoint a
        production cluster. The refusal names the variable, so the strict
        reading costs a line of configuration rather than a mystery.
        """
        wanted = admin_role()
        if not wanted:
            return False

        return wanted.casefold() in {role.casefold() for role in self.roles}


class JwtClaims:
    #: The longest a token may still be valid for when it is presented. An
    #: operator token from an identity provider lives minutes to hours; an
    #: ``exp`` further out than this (the pentest used the year 33658) is a
    #: token nobody should hold, and is refused.
    MAX_TOKEN_LIFETIME_SECONDS = 24 * 60 * 60
    #: How far ahead of this clock a token's ``iat`` may be.
    CLOCK_SKEW_SECONDS = 300
    #: 9999-12-31T23:59:59Z: no timestamp claim is larger.
    MAX_TIMESTAMP = 253402300799

    def __init__(self, issuer: Optional[str], audience: Optional[str], clock) -> None:
        self._issuer = issuer
        self._audience = audience
        self._clock = clock

    def principal(self, claims: Mapping[str, Any]) -> Principal:
        self.validate(claims)
        subject = claims.get("sub")
        if not isinstance(subject, str) or not subject.strip():
            raise AuthenticationError("token subject is required")
        projects = self.claim_strings(claims, ("projects", "project", "project_id"))
        if not projects:
            raise AuthenticationError("token project claim is required")
        # "groups" is read alongside "roles" because an enterprise IdP
        # usually emits group membership under that name, and a deployment
        # should not have to remap a claim to name its administrators.
        roles = self.claim_strings(claims, ("roles", "role", "groups", "group"))
        return Principal(subject.strip(), frozenset(projects), frozenset(roles), claims)

    def validate(self, claims: Mapping[str, Any]) -> None:
        if not isinstance(claims, Mapping):
            raise AuthenticationError("malformed bearer token")
        now = self._clock()
        # A token with no expiry is valid for ever once it leaks, so one is
        # required rather than checked only when present.
        if claims.get("exp") is None:
            raise AuthenticationError("token exp claim is required")
        for name in ("exp", "nbf", "iat"):
            value = claims.get(name)
            if value is None:
                continue
            # A number, finite: NaN compares false with everything and so
            # passed every check, and Infinity never expires.
            # (The range check is false for NaN.)
            if isinstance(value, bool) or not isinstance(value, (int, float)) \
                    or not 0 <= value <= self.MAX_TIMESTAMP:
                raise AuthenticationError("token {} claim is invalid".format(name))
            if (
                (name == "exp" and (now >= value or value > now + self.MAX_TOKEN_LIFETIME_SECONDS))
                or (name == "nbf" and now < value)
                or (name == "iat" and value > now + self.CLOCK_SKEW_SECONDS)
            ):
                raise AuthenticationError("token {} claim is invalid".format(name))
        if self._issuer is not None and claims.get("iss") != self._issuer:
            raise AuthenticationError("token issuer is invalid")
        if self._audience is not None:
            audience = claims.get("aud")
            values = audience if isinstance(audience, list) else [audience]
            if self._audience not in values:
                raise AuthenticationError("token audience is invalid")

    @staticmethod
    def claim_strings(claims: Mapping[str, Any], names: Sequence[str]):
        for name in names:
            value = claims.get(name)
            if isinstance(value, str) and value.strip():
                return {value.strip()}
            if isinstance(value, (list, tuple, set)):
                values = {item.strip() for item in value if isinstance(item, str) and item.strip()}
                if values:
                    return values
        return set()


def _refuse_constant(name: str):
    raise ValueError("{} is not a JSON number".format(name))


class HmacJwtAuthenticator:
    """Verify compact JWTs signed with a configured OIDC-compatible HMAC key."""

    def __init__(
        self,
        secret: str,
        issuer: Optional[str] = None,
        audience: Optional[str] = None,
        clock=time.time,
    ) -> None:
        if not secret:
            raise ValueError("JWT signing secret is required")
        self._secret = secret.encode("utf-8")
        self._claims = JwtClaims(issuer, audience, clock)

    def authenticate(self, authorization: str) -> Principal:
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            raise AuthenticationError("Bearer authorization is required")
        parts = token.split(".")
        if len(parts) != 3:
            raise AuthenticationError("malformed bearer token")
        encoded_header, encoded_payload, encoded_signature = parts
        try:
            header = self._decode_json(encoded_header)
            claims = self._decode_json(encoded_payload)
            signature = self._decode(encoded_signature)
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise AuthenticationError("malformed bearer token") from error
        if header.get("alg") != "HS256" or header.get("typ", "JWT") != "JWT":
            raise AuthenticationError("unsupported bearer token algorithm")
        expected = hmac.new(
            self._secret,
            (encoded_header + "." + encoded_payload).encode("ascii"),
            hashlib.sha256,
        ).digest()
        if not hmac.compare_digest(signature, expected):
            raise AuthenticationError("invalid bearer token signature")
        return self._claims.principal(claims)

    @staticmethod
    def _decode(value: str) -> bytes:
        return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))

    @classmethod
    def _decode_json(cls, value: str) -> dict:
        """One JWT segment: a JSON object, nothing else. NaN and Infinity are
        not JSON (RFC 8259) and are refused, as is any other top-level type."""
        document = json.loads(cls._decode(value).decode("utf-8"), parse_constant=_refuse_constant)
        if not isinstance(document, dict):
            raise ValueError("JWT segment is not a JSON object")
        return document


class JwksJwtAuthenticator:
    """Verify RS256 bearer tokens against a rotating OIDC JWKS document.

    The key set is fetched only by a request that needs it, and at most once
    per ``min_refresh_seconds`` however many requests ask: a token naming an
    unknown ``kid`` costs nothing more than a dictionary lookup until the
    interval has passed, so an unauthenticated caller cannot make the Master
    fetch the JWKS (or wait for it) on every request. Only one fetch runs at a
    time; a request that would need a second one while the first is in flight
    is refused as an unknown key rather than queued behind it. A failed
    refresh keeps the last good key set, but only for ``max_stale_seconds``
    after it was fetched: past that every token is refused until a refresh
    succeeds, so keys the identity provider has revoked are not trusted
    forever because its endpoint is down. The document is read up to
    ``max_document_bytes``.

    The JWKS URL and the issuer are https (plain http only to a loopback
    address with ARTIO_ALLOW_LOOPBACK_HTTP=1), and a redirect that leaves
    https is not followed. A key set with two keys under one ``kid`` is
    refused whole, and RSA keys shorter than 2048 bits are ignored. Requests run this off the event loop (see
    ``api.authenticate_requests``), so a slow identity provider delays only
    the requests that need the fetch.
    """

    DEFAULT_MIN_REFRESH_SECONDS = 60
    DEFAULT_MAX_DOCUMENT_BYTES = 1024 * 1024
    # How long a key set outlives failed refreshes by default: a key the
    # identity provider has revoked is trusted at most the cache lifetime
    # (ARTIO_ORCHESTRA_OIDC_JWKS_CACHE_SECONDS, 300 s) while refreshes work,
    # and at most this long while they fail. See docs/AUTHENTICATION.md.
    DEFAULT_MAX_STALE_SECONDS = 60 * 60
    # The longest a key set may outlive failed refreshes: keys the identity
    # provider has revoked are trusted at most this long.
    MAXIMUM_MAX_STALE_SECONDS = 7 * 24 * 60 * 60
    MAX_STALE_VARIABLE = "ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS"
    MINIMUM_RSA_BITS = 2048
    FETCH_TIMEOUT_SECONDS = 5

    def __init__(
        self,
        jwks_url: str,
        issuer: str,
        audience: str,
        cache_seconds: int = 300,
        clock=time.time,
        fetch: Optional[Callable[[str], Mapping[str, Any]]] = None,
        min_refresh_seconds: float = DEFAULT_MIN_REFRESH_SECONDS,
        max_document_bytes: int = DEFAULT_MAX_DOCUMENT_BYTES,
        max_stale_seconds: float = DEFAULT_MAX_STALE_SECONDS,
    ) -> None:
        if not jwks_url or not issuer or not audience:
            raise ValueError("JWKS URL, issuer, and audience are required")
        require_https_url(jwks_url, "ARTIO_ORCHESTRA_OIDC_JWKS_URL")
        require_https_url(issuer, "ARTIO_ORCHESTRA_OIDC_ISSUER")
        if cache_seconds <= 0:
            raise ValueError("JWKS cache seconds must be positive")
        if min_refresh_seconds <= 0:
            raise ValueError("JWKS minimum refresh interval must be positive")
        if max_document_bytes <= 0:
            raise ValueError("JWKS maximum document size must be positive")
        max_stale_seconds = self.max_stale_seconds(max_stale_seconds)
        if max_stale_seconds < cache_seconds:
            raise ValueError(
                "JWKS maximum stale age must be at least the cache lifetime ({} s)".format(cache_seconds)
            )
        self._jwks_url = jwks_url
        self._max_stale_seconds = float(max_stale_seconds)
        self._cache_seconds = cache_seconds
        self._min_refresh_seconds = float(min_refresh_seconds)
        self._max_document_bytes = max_document_bytes
        self._clock = clock
        self._fetch = fetch or self._fetch_json
        self._claims = JwtClaims(issuer, audience, clock)
        self._keys = {}
        self._expires_at = 0.0
        # When the key set in use was fetched.
        self._fetched_at = 0.0
        # Start of the last fetch, successful or not; None before the first.
        self._last_attempt: Optional[float] = None
        self._refresh_lock = threading.Lock()

    @classmethod
    def max_stale_seconds(cls, value: Any) -> float:
        """The maximum stale age, as a number of seconds: finite, positive and
        at most seven days. ``inf`` or ``nan`` would trust a key set (and so a
        revoked key) forever; refused, naming the variable."""
        try:
            seconds = float(value)
        except (TypeError, ValueError) as error:
            raise ValueError("{} must be a number of seconds".format(cls.MAX_STALE_VARIABLE)) from error
        if not math.isfinite(seconds) or seconds <= 0:
            raise ValueError("{} must be a finite number of seconds greater than 0".format(
                cls.MAX_STALE_VARIABLE))
        if seconds > cls.MAXIMUM_MAX_STALE_SECONDS:
            raise ValueError("{} must be at most {} (7 days)".format(
                cls.MAX_STALE_VARIABLE, cls.MAXIMUM_MAX_STALE_SECONDS))
        return seconds

    def key_set_age_seconds(self) -> Optional[float]:
        """Seconds since the key set in use was fetched; None with no key set."""
        if not self._keys:
            return None
        return max(0.0, self._clock() - self._fetched_at)

    def prometheus(self) -> str:
        """The key set's age and the stale limit, for /metrics: an age past
        the cache lifetime means refreshes are failing, and revoked keys stay
        trusted until it reaches the limit."""
        lines = [
            "# HELP artio_orchestra_oidc_jwks_max_stale_seconds Longest the OIDC key set is used while refreshes fail.",
            "# TYPE artio_orchestra_oidc_jwks_max_stale_seconds gauge",
            "artio_orchestra_oidc_jwks_max_stale_seconds {:g}".format(self._max_stale_seconds),
            "# HELP artio_orchestra_oidc_jwks_cache_seconds How long a fetched OIDC key set is used before a refresh.",
            "# TYPE artio_orchestra_oidc_jwks_cache_seconds gauge",
            "artio_orchestra_oidc_jwks_cache_seconds {:g}".format(self._cache_seconds),
        ]
        age = self.key_set_age_seconds()
        if age is not None:
            lines += [
                "# HELP artio_orchestra_oidc_jwks_age_seconds Seconds since the OIDC key set in use was fetched.",
                "# TYPE artio_orchestra_oidc_jwks_age_seconds gauge",
                "artio_orchestra_oidc_jwks_age_seconds {:.3f}".format(age),
            ]
        return "\n".join(lines) + "\n"

    def authenticate(self, authorization: str) -> Principal:
        scheme, _, token = authorization.partition(" ")
        if scheme.lower() != "bearer" or not token.strip():
            raise AuthenticationError("Bearer authorization is required")
        parts = token.split(".")
        if len(parts) != 3:
            raise AuthenticationError("malformed bearer token")
        encoded_header, encoded_payload, encoded_signature = parts
        try:
            header = HmacJwtAuthenticator._decode_json(encoded_header)
            claims = HmacJwtAuthenticator._decode_json(encoded_payload)
            signature = HmacJwtAuthenticator._decode(encoded_signature)
        except (ValueError, UnicodeDecodeError, json.JSONDecodeError) as error:
            raise AuthenticationError("malformed bearer token") from error
        if header.get("alg") != "RS256" or header.get("typ", "JWT") != "JWT":
            raise AuthenticationError("unsupported bearer token algorithm")
        key_id = header.get("kid")
        if not isinstance(key_id, str) or not key_id:
            raise AuthenticationError("token key id is required")
        key = self._key(key_id)
        try:
            key.verify(
                signature,
                (encoded_header + "." + encoded_payload).encode("ascii"),
                padding.PKCS1v15(),
                hashes.SHA256(),
            )
        except InvalidSignature as error:
            raise AuthenticationError("invalid bearer token signature") from error
        return self._claims.principal(claims)

    def _key(self, key_id: str):
        self._drop_stale_keys()
        if self._clock() >= self._expires_at:
            # Expired (or never fetched): refresh if the interval allows. Only
            # a request with no key set at all waits for a fetch another
            # request is already making; one whose key is in the old set
            # carries on with it.
            self._maybe_refresh(wait=not self._keys)
        key = self._keys.get(key_id)
        if key is None:
            # Possibly a rotation: one refetch, rate-limited and single-flight.
            self._maybe_refresh(wait=False)
            key = self._keys.get(key_id)
        if key is None:
            if not self._keys:
                raise AuthenticationError("OIDC signing keys are unavailable")
            raise AuthenticationError("token signing key is unknown")
        return key

    def _drop_stale_keys(self) -> None:
        """Forget a key set older than the maximum stale age.

        Refreshes failing for that long leave no keys at all, so every token
        is refused ("signing keys are unavailable") until one succeeds."""
        if not self._keys:
            return
        age = self._clock() - self._fetched_at
        if age > self._max_stale_seconds:
            LOGGER.error(
                "OIDC JWKS from %s is %.0f s old and every refresh since has failed; "
                "refusing all tokens until a refresh succeeds (maximum stale age %.0f s)",
                self._jwks_url, age, self._max_stale_seconds,
            )
            self._keys = {}

    def _maybe_refresh(self, wait: bool) -> None:
        """Fetch the key set unless a fetch started less than the minimum interval ago.

        ``wait`` decides what happens when another request is already
        fetching: False returns at once, so the caller decides with the keys
        it has; True waits for that fetch (bounded by its timeout). Only a
        request that has no key set at all waits, so an unknown ``kid`` never
        queues anything.
        """
        if not self._refresh_due():
            return
        timeout = 2 * self.FETCH_TIMEOUT_SECONDS if wait else 0
        if not self._refresh_lock.acquire(blocking=wait, timeout=timeout if wait else -1):
            return
        try:
            # Re-checked under the lock: whoever held it may just have fetched.
            if not self._refresh_due():
                return
            self._last_attempt = self._clock()
            try:
                self._refresh()
            except AuthenticationError:
                LOGGER.warning("OIDC JWKS refresh from %s failed; keeping %d cached keys",
                               self._jwks_url, len(self._keys))
        finally:
            self._refresh_lock.release()

    def _refresh_due(self) -> bool:
        if self._last_attempt is None:
            return True
        since = self._clock() - self._last_attempt
        # A clock that moved backwards must not stop refreshes for good.
        return since < 0 or since >= self._min_refresh_seconds

    def _refresh(self) -> None:
        try:
            document = self._fetch(self._jwks_url)
            keys = document.get("keys")
            if not isinstance(keys, list):
                raise ValueError("JWKS keys must be a list")
            parsed = {}
            for value in keys:
                if not isinstance(value, Mapping) or value.get("kty") != "RSA" or value.get("use", "sig") != "sig":
                    continue
                key_id = value.get("kid")
                modulus = value.get("n")
                exponent = value.get("e")
                if not all(isinstance(item, str) and item for item in (key_id, modulus, exponent)):
                    continue
                if key_id in parsed:
                    # Which of the two would verify a token is not ours to guess.
                    raise ValueError("JWKS has more than one signing key with kid {!r}".format(key_id))
                numbers = rsa.RSAPublicNumbers(
                    int.from_bytes(HmacJwtAuthenticator._decode(exponent), "big"),
                    int.from_bytes(HmacJwtAuthenticator._decode(modulus), "big"),
                )
                if numbers.n.bit_length() < self.MINIMUM_RSA_BITS:
                    LOGGER.warning(
                        "OIDC JWKS key %r is a %d-bit RSA key; keys under %d bits are ignored",
                        key_id, numbers.n.bit_length(), self.MINIMUM_RSA_BITS,
                    )
                    parsed[key_id] = None
                    continue
                parsed[key_id] = numbers.public_key()
            parsed = {key_id: key for key_id, key in parsed.items() if key is not None}
            if not parsed:
                raise ValueError("JWKS contains no usable RSA signing keys")
        except (OSError, ValueError, TypeError, AttributeError, json.JSONDecodeError) as error:
            raise AuthenticationError("OIDC signing keys are unavailable") from error
        self._keys = parsed
        self._fetched_at = self._clock()
        self._expires_at = self._fetched_at + self._cache_seconds

    def _fetch_json(self, url: str) -> Mapping[str, Any]:
        # The scheme was checked in __init__ (https, or loopback http in
        # development); the URL is the operator's ARTIO_ORCHESTRA_OIDC_JWKS_URL,
        # never request input. Redirects are held to the same rule. The proxy
        # variables are read by the estate's proxy rule, not urllib's.
        opener = urllib.request.build_opener(egressproxy.ProxyHandler(), _HttpsOnlyRedirect())
        with opener.open(url, timeout=self.FETCH_TIMEOUT_SECONDS) as response:  # nosec B310 -- operator-configured https JWKS URL, scheme validated in __init__ and on every redirect  # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected
            body = response.read(self._max_document_bytes + 1)
        if len(body) > self._max_document_bytes:
            raise ValueError(
                "JWKS document is larger than {} bytes".format(self._max_document_bytes)
            )
        return json.loads(body.decode("utf-8"))


class _HttpsOnlyRedirect(urllib.request.HTTPRedirectHandler):
    """Follows a redirect only to where the original URL could have pointed:
    https, never from https to plain http."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        target = urllib.parse.urljoin(req.full_url, newurl)
        if urllib.parse.urlsplit(req.full_url).scheme == "https" and \
                urllib.parse.urlsplit(target).scheme != "https":
            raise ValueError("JWKS redirect from https to {} refused".format(
                urllib.parse.urlsplit(target).scheme or "a relative URL"))
        require_https_url(target, "JWKS redirect target")
        return super().redirect_request(req, fp, code, msg, headers, newurl)
