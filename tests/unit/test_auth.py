import base64
import hashlib
import hmac
import json
import time

from cryptography.hazmat.primitives import hashes
from cryptography.hazmat.primitives.asymmetric import padding, rsa
from fastapi.testclient import TestClient

from artio_orchestra_master.api import create_api
from artio_orchestra_master.auth import AuthenticationError, HmacJwtAuthenticator, JwksJwtAuthenticator


def token(claims, secret="test-secret"):
    def encode(value):
        return base64.urlsafe_b64encode(
            json.dumps(value, separators=(",", ":")).encode("utf-8")
        ).rstrip(b"=").decode("ascii")

    header = encode({"alg": "HS256", "typ": "JWT"})
    payload = encode(claims)
    signing_input = (header + "." + payload).encode("ascii")
    signature = base64.urlsafe_b64encode(
        hmac.new(secret.encode("utf-8"), signing_input, hashlib.sha256).digest()
    ).rstrip(b"=").decode("ascii")
    return ".".join((header, payload, signature))


def rsa_token(claims, private_key, key_id):
    def encode(value):
        return base64.urlsafe_b64encode(
            json.dumps(value, separators=(",", ":")).encode("utf-8")
        ).rstrip(b"=").decode("ascii")

    header = encode({"alg": "RS256", "typ": "JWT", "kid": key_id})
    payload = encode(claims)
    signing_input = (header + "." + payload).encode("ascii")
    signature = base64.urlsafe_b64encode(
        private_key.sign(signing_input, padding.PKCS1v15(), hashes.SHA256())
    ).rstrip(b"=").decode("ascii")
    return ".".join((header, payload, signature))


def jwk(private_key, key_id):
    numbers = private_key.public_key().public_numbers()

    def encode_integer(value):
        size = (value.bit_length() + 7) // 8
        return base64.urlsafe_b64encode(value.to_bytes(size, "big")).rstrip(b"=").decode("ascii")

    return {
        "kty": "RSA",
        "use": "sig",
        "alg": "RS256",
        "kid": key_id,
        "n": encode_integer(numbers.n),
        "e": encode_integer(numbers.e),
    }


def test_hmac_jwt_validates_signature_claims_and_project_roles() -> None:
    authenticator = HmacJwtAuthenticator(
        "test-secret", issuer="https://issuer.example", audience="artio-orchestra"
    )
    principal = authenticator.authenticate(
        "Bearer " + token({
            "sub": "operator@example.com",
            "projects": ["finance"],
            "roles": ["operator"],
            "iss": "https://issuer.example",
            "aud": "artio-orchestra",
            "exp": time.time() + 60,
        })
    )

    assert principal.subject == "operator@example.com"
    assert principal.can_access_project("finance")
    assert principal.can_mutate()


def test_hmac_jwt_rejects_bad_signature_and_missing_claims() -> None:
    authenticator = HmacJwtAuthenticator("test-secret")

    for value in (
        "Bearer " + token({"sub": "operator", "projects": ["finance"], "exp": time.time() + 60}, "wrong-secret"),
        "Bearer " + token({"sub": "operator", "exp": time.time() + 60}),
    ):
        try:
            authenticator.authenticate(value)
        except ValueError:
            pass
        else:
            raise AssertionError("invalid token was accepted")


def test_api_jwt_mode_requires_bearer_and_uses_project_claim() -> None:
    client = TestClient(
        create_api(
            auth_mode="jwt",
            authenticator=HmacJwtAuthenticator("test-secret"),
        )
    )

    assert client.get("/projects/finance/environments").status_code == 401
    bearer = "Bearer " + token({
        "sub": "operator@example.com",
        "projects": ["finance"],
        "roles": ["operator"],
        "exp": time.time() + 60,
    })
    assert client.get(
        "/projects/finance/environments", headers={"Authorization": bearer}
    ).status_code == 200
    assert client.get(
        "/projects/other/environments", headers={"Authorization": bearer}
    ).status_code == 403


def test_jwks_jwt_validates_rs256_and_refreshes_unknown_key() -> None:
    # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
    first_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
    rotated_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    documents = [
        {"keys": [jwk(first_key, "first")]},
        {"keys": [jwk(rotated_key, "rotated")]},
    ]
    fetch_count = 0
    offset = 0.0

    def fetch(_url):
        nonlocal fetch_count
        document = documents[min(fetch_count, len(documents) - 1)]
        fetch_count += 1
        return document

    authenticator = JwksJwtAuthenticator(
        "https://issuer.example/.well-known/jwks.json",
        issuer="https://issuer.example",
        audience="artio-orchestra",
        fetch=fetch,
        clock=lambda: time.time() + offset,
    )
    claims = {
        "sub": "operator@example.com",
        "projects": ["finance"],
        "roles": ["operator"],
        "iss": "https://issuer.example",
        "aud": "artio-orchestra",
        "exp": time.time() + 3600,
    }

    assert authenticator.authenticate("Bearer " + rsa_token(claims, first_key, "first")).subject == "operator@example.com"
    # A rotated key is fetched once the minimum refresh interval has passed.
    offset = JwksJwtAuthenticator.DEFAULT_MIN_REFRESH_SECONDS
    assert authenticator.authenticate("Bearer " + rsa_token(claims, rotated_key, "rotated")).can_mutate()
    assert fetch_count == 2


def test_jwks_jwt_rejects_unknown_key_and_wrong_signature() -> None:
    # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
    trusted_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
    untrusted_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    authenticator = JwksJwtAuthenticator(
        "https://issuer.example/jwks",
        issuer="https://issuer.example",
        audience="artio-orchestra",
        fetch=lambda _url: {"keys": [jwk(trusted_key, "trusted")]},
    )
    claims = {
        "sub": "operator",
        "projects": ["finance"],
        "iss": "https://issuer.example",
        "aud": "artio-orchestra",
        "exp": time.time() + 60,
    }

    for bearer in (
        rsa_token(claims, untrusted_key, "unknown"),
        rsa_token(claims, untrusted_key, "trusted"),
    ):
        try:
            authenticator.authenticate("Bearer " + bearer)
        except AuthenticationError:
            pass
        else:
            raise AssertionError("invalid RS256 token was accepted")


def test_api_jwks_mode_uses_verified_principal() -> None:
    # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    authenticator = JwksJwtAuthenticator(
        "https://issuer.example/jwks",
        issuer="https://issuer.example",
        audience="artio-orchestra",
        fetch=lambda _url: {"keys": [jwk(private_key, "active")]},
    )
    client = TestClient(create_api(auth_mode="jwks", authenticator=authenticator))
    bearer = rsa_token({
        "sub": "operator@example.com",
        "projects": ["finance"],
        "roles": ["operator"],
        "iss": "https://issuer.example",
        "aud": "artio-orchestra",
        "exp": time.time() + 60,
    }, private_key, "active")

    assert client.get(
        "/projects/finance/environments",
        headers={"Authorization": "Bearer " + bearer},
    ).status_code == 200


def _refused(authenticator, bearer) -> str:
    try:
        authenticator.authenticate("Bearer " + bearer)
    except AuthenticationError as error:
        return str(error)
    raise AssertionError("token was accepted")


def test_hmac_jwt_requires_an_expiry() -> None:
    authenticator = HmacJwtAuthenticator("test-secret")
    claims = {"sub": "operator", "projects": ["finance"], "roles": ["operator"]}

    assert _refused(authenticator, token(claims)) == "token exp claim is required"
    assert _refused(authenticator, token({**claims, "exp": None})) == "token exp claim is required"
    assert _refused(authenticator, token({**claims, "exp": time.time() - 1})) == "token exp claim is invalid"
    assert _refused(authenticator, token({**claims, "exp": "tomorrow"})) == "token exp claim is invalid"
    assert _refused(authenticator, token({**claims, "exp": True})) == "token exp claim is invalid"
    assert authenticator.authenticate("Bearer " + token({**claims, "exp": time.time() + 60})).subject == "operator"


def test_jwks_jwt_requires_an_expiry() -> None:
    # nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    authenticator = JwksJwtAuthenticator(
        "https://issuer.example/jwks",
        issuer="https://issuer.example",
        audience="artio-orchestra",
        fetch=lambda _url: {"keys": [jwk(private_key, "active")]},
    )
    claims = {
        "sub": "operator",
        "projects": ["finance"],
        "iss": "https://issuer.example",
        "aud": "artio-orchestra",
    }

    assert _refused(authenticator, rsa_token(claims, private_key, "active")) == "token exp claim is required"


def test_api_refuses_a_token_without_an_expiry() -> None:
    client = TestClient(create_api(auth_mode="jwt", authenticator=HmacJwtAuthenticator("test-secret")))
    bearer = "Bearer " + token({"sub": "operator@example.com", "projects": ["finance"], "roles": ["operator"]})

    response = client.get("/projects/finance/environments", headers={"Authorization": bearer})

    assert response.status_code == 401
    assert response.json()["detail"] == "token exp claim is required"
