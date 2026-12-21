"""A minimal OpenID Connect issuer for workload identity exchange.

Orchestra signs one short-lived RS256 token per run. AWS STS, Google STS and
Microsoft Entra verify it against the issuer's published keys and, if their
trust configuration accepts the issuer, subject and audience, return
short-lived cloud credentials. Nothing here is a login flow: there is no
authorization endpoint, no client registration and no refresh token.

Two halves, deliberately separate so the private key lives only where tokens
are minted:

- ``OidcTokenIssuer`` holds the private key (read from a file, normally a
  mounted Secret) and signs tokens. The Master's scheduler and
  outcome-consumer use it.
- ``discovery_document`` and ``jwks_document`` describe the issuer from
  public keys alone. The Master API serves them, and ``python -m
  artio_orchestra_identity.oidc_issuer publish`` writes them to a directory
  for static hosting.
"""

import argparse
import base64
import hashlib
import ipaddress
import json
import logging
import os
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Union
from urllib.parse import urlsplit
from uuid import uuid4

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import padding, rsa

LOGGER = logging.getLogger(__name__)

#: Set to 1 to allow plain http to a loopback address on Artio's own links
#: (local fakes, development). Anything else, and every non-loopback http URL,
#: is refused: the links carry tokens and signing keys.
LOOPBACK_HTTP_VARIABLE = "ARTIO_ALLOW_LOOPBACK_HTTP"


MIN_TOKEN_TTL_SECONDS = 60
MAX_TOKEN_TTL_SECONDS = 3600
MIN_RSA_KEY_BITS = 2048
DISCOVERY_PATH = "/.well-known/openid-configuration"
JWKS_PATH = "/.well-known/jwks.json"
REGISTERED_CLAIMS = frozenset({"iss", "sub", "aud", "iat", "nbf", "exp", "jti"})


def b64url(data: bytes) -> str:
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def b64url_decode(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


def _int_bytes(value: int) -> bytes:
    return value.to_bytes((value.bit_length() + 7) // 8 or 1, "big")


def is_loopback_host(host: Optional[str], literal: bool = False) -> bool:
    """A loopback address. ``literal`` accepts only an IP literal (127.0.0.0/8,
    ::1), not the name ``localhost``, whose resolution is the host's to change."""
    if not host:
        return False
    if host == "localhost":
        return not literal
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def loopback_http_allowed(environment: Optional[Mapping[str, str]] = None) -> bool:
    values = os.environ if environment is None else environment
    return values.get(LOOPBACK_HTTP_VARIABLE, "").strip() == "1"


def require_https_url(
    url: str,
    name: str,
    environment: Optional[Mapping[str, str]] = None,
    literal_loopback: bool = False,
) -> str:
    """https with a host. Plain http only to a loopback address, and only when
    ARTIO_ALLOW_LOOPBACK_HTTP=1 says this is a development setup (logged
    loudly). Anything else is refused. ``literal_loopback`` narrows the http
    exception to an IP literal (127.0.0.1, [::1]): ``localhost`` is refused."""
    parts = urlsplit(url)
    if parts.scheme == "https" and parts.hostname:
        return url
    if parts.scheme == "http" and is_loopback_host(parts.hostname, literal=literal_loopback):
        if loopback_http_allowed(environment):
            LOGGER.warning(
                "%s is plain http to a loopback address, allowed only because %s=1: "
                "development only, never in production", name, LOOPBACK_HTTP_VARIABLE,
            )
            return url
        raise ValueError(
            "{} is plain http: https is required (http to a loopback address only "
            "with {}=1, for development)".format(name, LOOPBACK_HTTP_VARIABLE)
        )
    if parts.scheme == "http":
        raise ValueError(
            "{} must be an https:// URL (plain http only to a {}loopback address, with "
            "{}=1, for development)".format(
                name, "literal " if literal_loopback else "", LOOPBACK_HTTP_VARIABLE)
        )
    raise ValueError("{} must be an https:// URL".format(name))


def require_secure_url(url: str, name: str) -> str:
    """HTTPS (see require_https_url), with no credentials, query or fragment."""
    parts = urlsplit(url)
    require_https_url(url, name)
    if parts.query or parts.fragment or parts.username or parts.password:
        raise ValueError("{} cannot carry credentials, a query or a fragment".format(name))
    return url


def validate_issuer_url(issuer_url: str) -> str:
    issuer_url = (issuer_url or "").strip()
    if not issuer_url:
        raise ValueError("identity issuer URL is required")
    require_secure_url(issuer_url, "identity issuer URL")
    if issuer_url.endswith("/"):
        raise ValueError("identity issuer URL must not end with '/': clouds compare iss exactly")
    return issuer_url


def public_jwk(public_key: rsa.RSAPublicKey) -> Dict[str, str]:
    numbers = public_key.public_numbers()
    jwk = {"e": b64url(_int_bytes(numbers.e)), "kty": "RSA", "n": b64url(_int_bytes(numbers.n))}
    jwk["kid"] = jwk_thumbprint(jwk)
    jwk["use"] = "sig"
    jwk["alg"] = "RS256"
    return jwk


def jwk_thumbprint(jwk: Mapping[str, str]) -> str:
    """RFC 7638 SHA-256 thumbprint: the key id both halves agree on unaided."""
    canonical = json.dumps(
        {"e": jwk["e"], "kty": "RSA", "n": jwk["n"]}, separators=(",", ":"), sort_keys=True
    )
    return b64url(hashlib.sha256(canonical.encode("ascii")).digest())


def _check_rsa(key: Any, what: str) -> None:
    if not isinstance(key, (rsa.RSAPrivateKey, rsa.RSAPublicKey)):
        raise ValueError("{} must be an RSA key (RS256 is what all three clouds accept)".format(what))
    if key.key_size < MIN_RSA_KEY_BITS:
        raise ValueError("{} must be at least {} bits".format(what, MIN_RSA_KEY_BITS))


def load_signing_key(path: Path) -> rsa.RSAPrivateKey:
    data = Path(path).read_bytes()
    try:
        key = serialization.load_pem_private_key(data, password=None)
    except (ValueError, TypeError) as error:
        raise ValueError("identity issuer signing key is not an unencrypted PEM private key") from error
    _check_rsa(key, "identity issuer signing key")
    return key


def load_public_keys(path: Path) -> List[rsa.RSAPublicKey]:
    """Every ``PUBLIC KEY`` block in a PEM bundle: the current key and, during
    a rotation, the next or previous one. A private key here is refused so the
    API container is never handed one by mistake."""
    text = Path(path).read_text(encoding="ascii")
    if "PRIVATE KEY" in text:
        raise ValueError("identity issuer public key file contains a private key")
    begin, end = "-----BEGIN PUBLIC KEY-----", "-----END PUBLIC KEY-----"
    keys = []
    remaining = text
    while begin in remaining:
        start = remaining.index(begin)
        stop = remaining.index(end, start) + len(end)
        key = serialization.load_pem_public_key(remaining[start:stop].encode("ascii"))
        _check_rsa(key, "identity issuer public key")
        keys.append(key)
        remaining = remaining[stop:]
    if not keys:
        raise ValueError("identity issuer public key file contains no PUBLIC KEY block")
    return keys


def discovery_document(issuer_url: str) -> Dict[str, Any]:
    issuer_url = validate_issuer_url(issuer_url)
    return {
        "issuer": issuer_url,
        "jwks_uri": issuer_url + JWKS_PATH,
        "response_types_supported": ["id_token"],
        "subject_types_supported": ["public"],
        "id_token_signing_alg_values_supported": ["RS256"],
        "claims_supported": [
            "iss", "sub", "aud", "iat", "nbf", "exp", "jti",
            "project", "job", "run_id", "attempt_id", "environment", "agent",
            "artio_purpose",
        ],
    }


def jwks_document(public_keys: Sequence[rsa.RSAPublicKey]) -> Dict[str, Any]:
    keys = []
    seen = set()
    for key in public_keys:
        _check_rsa(key, "identity issuer public key")
        jwk = public_jwk(key)
        if jwk["kid"] not in seen:
            seen.add(jwk["kid"])
            keys.append(jwk)
    if not keys:
        raise ValueError("JWKS needs at least one key")
    return {"keys": keys}


@dataclass(frozen=True)
class IssuedToken:
    token: str
    jti: str
    issued_at: int
    expires_at: int

    def __repr__(self) -> str:  # never show the token itself
        return "IssuedToken(jti={!r}, expires_at={})".format(self.jti, self.expires_at)


class OidcTokenIssuer:
    def __init__(
        self,
        issuer_url: str,
        signing_key: rsa.RSAPrivateKey,
        clock: Callable[[], float] = time.time,
    ) -> None:
        self._issuer = validate_issuer_url(issuer_url)
        _check_rsa(signing_key, "identity issuer signing key")
        self._key = signing_key
        self._kid = public_jwk(signing_key.public_key())["kid"]
        self._clock = clock

    @classmethod
    def from_file(cls, issuer_url: str, key_file: Path, clock: Callable[[], float] = time.time) -> "OidcTokenIssuer":
        return cls(issuer_url, load_signing_key(key_file), clock=clock)

    @property
    def issuer(self) -> str:
        return self._issuer

    @property
    def key_id(self) -> str:
        return self._kid

    def public_key(self) -> rsa.RSAPublicKey:
        return self._key.public_key()

    def issue(
        self,
        subject: str,
        audience: Union[str, Sequence[str]],
        ttl_seconds: int,
        claims: Optional[Mapping[str, Any]] = None,
    ) -> IssuedToken:
        """Sign one token. ``audience`` is one audience or several; with
        several, ``aud`` is a JSON array (RFC 7519 4.1.3), with one it stays
        the plain string every cloud token service expects."""
        if not subject or not subject.strip():
            raise ValueError("token subject is required")
        aud = _audience_claim(audience)
        if not MIN_TOKEN_TTL_SECONDS <= ttl_seconds <= MAX_TOKEN_TTL_SECONDS:
            raise ValueError(
                "token TTL must be between {} and {} seconds".format(
                    MIN_TOKEN_TTL_SECONDS, MAX_TOKEN_TTL_SECONDS
                )
            )
        extra = dict(claims or {})
        clash = REGISTERED_CLAIMS.intersection(extra)
        if clash:
            raise ValueError("claims cannot override registered claims: {}".format(sorted(clash)))
        now = int(self._clock())
        jti = str(uuid4())
        payload = {
            "iss": self._issuer,
            "sub": subject,
            "aud": aud,
            "iat": now,
            "nbf": now,
            "exp": now + ttl_seconds,
            "jti": jti,
            **extra,
        }
        header = {"alg": "RS256", "typ": "JWT", "kid": self._kid}
        signing_input = "{}.{}".format(
            b64url(json.dumps(header, separators=(",", ":"), sort_keys=True).encode("utf-8")),
            b64url(json.dumps(payload, separators=(",", ":"), sort_keys=True).encode("utf-8")),
        )
        signature = self._key.sign(signing_input.encode("ascii"), padding.PKCS1v15(), hashes.SHA256())
        return IssuedToken(
            token="{}.{}".format(signing_input, b64url(signature)),
            jti=jti,
            issued_at=now,
            expires_at=now + ttl_seconds,
        )


def _audience_claim(audience: Union[str, Sequence[str]]) -> Union[str, List[str]]:
    if isinstance(audience, str):
        values = [audience]
    elif isinstance(audience, Sequence):
        values = list(audience)
    else:
        raise ValueError("token audience must be text or a list of text")
    if not values or not all(isinstance(value, str) and value.strip() for value in values):
        raise ValueError("token audience is required")
    if len(set(values)) != len(values):
        raise ValueError("token audiences must be distinct")
    return values[0] if len(values) == 1 else values


def unverified_claims(token: str) -> Dict[str, Any]:
    """The payload of a compact JWT, without checking the signature.

    For the Agent, which only needs to read what the token says about the
    exchange it was minted for and when it expires; the cloud verifies the
    signature, and a token whose payload was altered fails there.
    """
    parts = token.split(".")
    if len(parts) != 3 or not all(parts):
        raise ValueError("malformed identity token")
    try:
        payload = json.loads(b64url_decode(parts[1]).decode("utf-8"))
    except (ValueError, UnicodeDecodeError) as error:
        raise ValueError("malformed identity token") from error
    if not isinstance(payload, dict):
        raise ValueError("malformed identity token")
    return payload


class TokenVerificationError(ValueError):
    """An Orchestra-issued token that does not verify. The message never
    repeats anything the token claims: until it verifies, it claims nothing."""


#: How far the Agent's clock may trail the Master's for ``nbf``/``iat``.
VERIFY_LEEWAY_SECONDS = 60
#: 9999-12-31T23:59:59Z: no timestamp claim is larger.
_MAX_TIMESTAMP = 253402300799


def _refuse_constant(name: str):
    raise ValueError("{} is not a JSON number".format(name))


def _json_object(segment: str) -> Dict[str, Any]:
    try:
        document = json.loads(b64url_decode(segment).decode("utf-8"), parse_constant=_refuse_constant)
    except (ValueError, UnicodeDecodeError) as error:
        raise TokenVerificationError("identity token is malformed") from error
    if not isinstance(document, dict):
        raise TokenVerificationError("identity token is malformed")
    return document


def verify_token(
    token: str,
    public_keys: Sequence[rsa.RSAPublicKey],
    issuer_url: str,
    clock: Callable[[], float] = time.time,
) -> Dict[str, Any]:
    """The claims of a token Orchestra issued, once its signature verifies.

    RS256 only, under a key in ``public_keys`` named by its RFC 7638
    thumbprint (the ``kid`` the issuer writes); ``iss`` must be the issuer,
    ``exp`` a finite time not yet passed, ``nbf`` and ``iat`` not in the
    future beyond a minute's skew, and ``jti`` present. Nothing in the token
    is read before the signature has verified, other than the header's
    algorithm and key id that choose how to verify it.
    """
    keys = {public_jwk(key)["kid"]: key for key in public_keys}
    if not keys:
        raise TokenVerificationError("no issuer public keys to verify identity tokens with")
    parts = token.split(".")
    if len(parts) != 3 or not all(parts):
        raise TokenVerificationError("identity token is malformed")
    header = _json_object(parts[0])
    if header.get("alg") != "RS256" or header.get("typ", "JWT") != "JWT":
        raise TokenVerificationError("identity token algorithm is not RS256")
    key = keys.get(header.get("kid")) if isinstance(header.get("kid"), str) else None
    if key is None:
        raise TokenVerificationError("identity token signing key is not one of the issuer's")
    try:
        signature = b64url_decode(parts[2])
        key.verify(signature, "{}.{}".format(parts[0], parts[1]).encode("ascii"),
                   padding.PKCS1v15(), hashes.SHA256())
    except (InvalidSignature, ValueError) as error:
        raise TokenVerificationError("identity token signature does not verify") from error
    claims = _json_object(parts[1])
    if claims.get("iss") != issuer_url:
        raise TokenVerificationError("identity token issuer is not this Orchestra's")
    now = clock()
    for name in ("exp", "nbf", "iat"):
        value = claims.get(name)
        if value is None and name != "exp":
            continue
        if isinstance(value, bool) or not isinstance(value, (int, float)) or not 0 <= value <= _MAX_TIMESTAMP:
            raise TokenVerificationError("identity token {} claim is invalid".format(name))
    if now >= claims["exp"]:
        raise TokenVerificationError("identity token has expired")
    for name in ("nbf", "iat"):
        if claims.get(name) is not None and claims[name] > now + VERIFY_LEEWAY_SECONDS:
            raise TokenVerificationError("identity token {} is in the future".format(name))
    if not isinstance(claims.get("jti"), str) or not claims["jti"].strip():
        raise TokenVerificationError("identity token has no jti")
    return claims


def publish(directory: Path, issuer_url: str, public_key_file: Path) -> List[Path]:
    """Write the discovery document and JWKS for static hosting."""
    keys = load_public_keys(public_key_file)
    well_known = Path(directory) / ".well-known"
    well_known.mkdir(parents=True, exist_ok=True)
    written = []
    for name, document in (
        ("openid-configuration", discovery_document(issuer_url)),
        ("jwks.json", jwks_document(keys)),
    ):
        path = well_known / name
        path.write_text(json.dumps(document, indent=2, sort_keys=True) + "\n", encoding="utf-8")
        written.append(path)
    return written


def main(arguments: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(
        prog="python -m artio_orchestra_identity.oidc_issuer",
        description="Write the identity issuer's discovery document and JWKS for static hosting.",
    )
    commands = parser.add_subparsers(dest="command", required=True)
    publish_command = commands.add_parser("publish")
    publish_command.add_argument("directory", type=Path)
    publish_command.add_argument("--issuer", required=True)
    publish_command.add_argument("--public-keys", required=True, type=Path)
    parsed = parser.parse_args(arguments)
    for path in publish(parsed.directory, parsed.issuer, parsed.public_keys):
        print(path)


if __name__ == "__main__":
    main()
