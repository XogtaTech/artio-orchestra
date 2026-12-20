"""The Master API publishes the identity issuer's discovery document and
JWKS, unauthenticated, from public keys only — and only when configured."""

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi.testclient import TestClient

from artio_orchestra_master.api import create_api


# nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
ISSUER = "https://orchestra.example.com"


@pytest.fixture
def public_keys(tmp_path):
    path = tmp_path / "public-keys.pem"
    path.write_bytes(KEY.public_key().public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo))
    return path


def test_discovery_and_jwks_are_served_without_authentication(monkeypatch, public_keys):
    monkeypatch.setenv("ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL", ISSUER)
    monkeypatch.setenv("ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE", str(public_keys))
    client = TestClient(create_api(auth_mode="header"))

    discovery = client.get("/.well-known/openid-configuration")
    jwks = client.get("/.well-known/jwks.json")

    assert discovery.status_code == 200
    assert discovery.json()["issuer"] == ISSUER
    assert discovery.json()["jwks_uri"] == ISSUER + "/.well-known/jwks.json"
    assert jwks.status_code == 200
    assert [key["kty"] for key in jwks.json()["keys"]] == ["RSA"]
    assert "d" not in jwks.json()["keys"][0]
    # Every other path still needs an identity.
    assert client.get("/projects/finance/environments").status_code in (401, 403)


def test_issuer_documents_are_absent_unless_configured(monkeypatch):
    monkeypatch.delenv("ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE", raising=False)
    client = TestClient(create_api(auth_mode="header"))

    assert client.get("/.well-known/jwks.json").status_code in (401, 404)


def test_public_keys_without_an_issuer_url_stop_startup(monkeypatch, public_keys):
    monkeypatch.delenv("ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL", raising=False)
    monkeypatch.setenv("ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE", str(public_keys))

    with pytest.raises(ValueError, match="ISSUER_URL"):
        create_api(auth_mode="header")
