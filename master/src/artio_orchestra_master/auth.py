import base64
import hashlib
import hmac
import ipaddress
import json
import time
import os
import urllib.request
from dataclasses import dataclass
from typing import Any, Callable, Mapping, Optional, Sequence

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa


class AuthenticationError(ValueError):
    pass


ADMIN_ROLE_ENV = "ARTIO_ORCHESTRA_ADMIN_ROLE"
HEADER_TRUST_ENV = "ARTIO_ORCHESTRA_HEADER_TRUST"
TRUSTED_PROXIES_ENV = "ARTIO_ORCHESTRA_TRUSTED_PROXIES"


def trusted_proxy_networks(raw: str) -> tuple:
    """The networks header mode accepts identity headers from.

    Header mode believes X-Artio-Orchestra-Operator-ID and its siblings as
    written, so they mean something only when they were written by a proxy
    that authenticated the caller first. Without a list of such proxies any
    caller who can reach the port is whoever it says, so header mode does not
    start without one. Entries are IP addresses or CIDR networks, separated by
    commas or whitespace; a single bad entry refuses the whole setting rather
    than silently trusting less (or more) than was meant.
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
    for entry in entries:
        try:
            networks.append(ipaddress.ip_network(entry, strict=False))
        except ValueError as error:
            raise ValueError(
                "{} entry {!r} is not an IP address or CIDR network".format(TRUSTED_PROXIES_ENV, entry)
            ) from error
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
        now = self._clock()
        # A token with no expiry is valid for ever once it leaks, so one is
        # required rather than checked only when present.
        if claims.get("exp") is None:
            raise AuthenticationError("token exp claim is required")
        for name in ("exp", "nbf"):
            value = claims.get(name)
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, (int, float))
                or (name == "exp" and now >= value) or (name == "nbf" and now < value)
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
    def _decode_json(cls, value: str):
        return json.loads(cls._decode(value).decode("utf-8"))


class JwksJwtAuthenticator:
    """Verify RS256 bearer tokens against a rotating OIDC JWKS document."""

    def __init__(
        self,
        jwks_url: str,
        issuer: str,
        audience: str,
        cache_seconds: int = 300,
        clock=time.time,
        fetch: Optional[Callable[[str], Mapping[str, Any]]] = None,
    ) -> None:
        if not jwks_url or not issuer or not audience:
            raise ValueError("JWKS URL, issuer, and audience are required")
        if cache_seconds <= 0:
            raise ValueError("JWKS cache seconds must be positive")
        self._jwks_url = jwks_url
        self._cache_seconds = cache_seconds
        self._clock = clock
        self._fetch = fetch or self._fetch_json
        self._claims = JwtClaims(issuer, audience, clock)
        self._keys = {}
        self._expires_at = 0.0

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
        if self._clock() >= self._expires_at:
            self._refresh()
        key = self._keys.get(key_id)
        if key is None:
            self._refresh()
            key = self._keys.get(key_id)
        if key is None:
            raise AuthenticationError("token signing key is unknown")
        return key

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
                parsed[key_id] = rsa.RSAPublicNumbers(
                    int.from_bytes(HmacJwtAuthenticator._decode(exponent), "big"),
                    int.from_bytes(HmacJwtAuthenticator._decode(modulus), "big"),
                ).public_key()
            if not parsed:
                raise ValueError("JWKS contains no usable RSA signing keys")
        except (OSError, ValueError, TypeError, json.JSONDecodeError) as error:
            raise AuthenticationError("OIDC signing keys are unavailable") from error
        self._keys = parsed
        self._expires_at = self._clock() + self._cache_seconds

    @staticmethod
    def _fetch_json(url: str) -> Mapping[str, Any]:
        with urllib.request.urlopen(url, timeout=5) as response:
            return json.loads(response.read().decode("utf-8"))
