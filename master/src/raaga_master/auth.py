import base64
import hashlib
import hmac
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


ADMIN_ROLE_ENV = "RAAGA_ADMIN_ROLE"


def admin_role() -> str:
    """The role or group whose holders may change settings."""
    return os.environ.get(ADMIN_ROLE_ENV, "").strip()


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
        return bool({"operator", "admin", "raaga:write"} & self.roles) or self.is_admin()

    def is_admin(self) -> bool:
        """True when this principal holds the configured administrator role.

        Raaga's settings are the environments jobs run in, the delegation
        grants that decide which identity an environment may assume, the
        resource pools that bound concurrency, and the business calendars that
        decide when every schedule in a project fires. Changing any of them
        changes the behaviour of jobs somebody else wrote, which is what marks
        them out from the jobs and schedules themselves.

        An unset RAAGA_ADMIN_ROLE means nobody holds it, not everybody. That
        is the same reading snook-api takes of SNOOK_ADMIN_GROUP and for the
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
        for name in ("exp", "nbf"):
            value = claims.get(name)
            if value is not None and (not isinstance(value, (int, float)) or (name == "exp" and now >= value) or (name == "nbf" and now < value)):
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
