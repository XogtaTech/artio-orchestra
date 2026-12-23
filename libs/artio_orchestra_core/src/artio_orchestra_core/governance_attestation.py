import json
from base64 import b64decode, b64encode
from dataclasses import dataclass
from typing import Mapping

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import (
    Ed25519PrivateKey,
    Ed25519PublicKey,
)


ATTESTATION_ALGORITHM = "Ed25519"


@dataclass(frozen=True)
class VerifiedAttestation:
    """A signature that verified, the key it verified with and the bytes it covers."""

    algorithm: str
    key_id: str
    signature: str
    public_key: Ed25519PublicKey
    payload: bytes


def canonical_bundle(bundle: Mapping[str, object]) -> bytes:
    return json.dumps(
        bundle,
        ensure_ascii=True,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")


class Ed25519BundleSigner:
    def __init__(self, key_id: str, private_key: Ed25519PrivateKey) -> None:
        if not isinstance(key_id, str) or not key_id.strip():
            raise ValueError("governance signing key_id must be a non-empty string")
        self._key_id = key_id.strip()
        self._private_key = private_key

    @classmethod
    def from_pem(cls, key_id: str, pem: bytes, password=None):
        key = serialization.load_pem_private_key(pem, password=password)
        if not isinstance(key, Ed25519PrivateKey):
            raise ValueError("governance signing key must be Ed25519")
        return cls(key_id, key)

    def sign(self, bundle: Mapping[str, object]):
        signature = self._private_key.sign(canonical_bundle(bundle))
        return {
            "algorithm": ATTESTATION_ALGORITHM,
            "key_id": self._key_id,
            "signature": b64encode(signature).decode("ascii"),
        }


class Ed25519BundleVerifier:
    def __init__(
        self,
        public_keys: Mapping[str, Ed25519PublicKey],
        source_keys: Mapping[str, str] = None,
    ) -> None:
        if not public_keys:
            raise ValueError("at least one governance verification key is required")
        self._public_keys = dict(public_keys)
        self._source_keys = dict(source_keys or {})

    @classmethod
    def from_pem(
        cls,
        public_keys: Mapping[str, bytes],
        source_keys: Mapping[str, str] = None,
    ):
        loaded = {}
        for key_id, pem in public_keys.items():
            key = serialization.load_pem_public_key(pem)
            if not isinstance(key, Ed25519PublicKey):
                raise ValueError("governance verification key must be Ed25519")
            loaded[key_id] = key
        return cls(loaded, source_keys)

    def verify(
        self,
        bundle: Mapping[str, object],
        attestation: object,
        expected_source: str,
    ) -> VerifiedAttestation:
        if not isinstance(attestation, dict):
            raise ValueError("governance bundle requires an attestation")
        if attestation.get("algorithm") != ATTESTATION_ALGORITHM:
            raise ValueError("unsupported governance attestation algorithm")
        key_id = attestation.get("key_id")
        if not isinstance(key_id, str) or not key_id.strip():
            raise ValueError("governance attestation requires key_id")
        expected_key = self._source_keys.get(expected_source, expected_source)
        if key_id != expected_key:
            raise ValueError("governance attestation key does not match outcome source")
        try:
            public_key = self._public_keys[key_id]
        except KeyError as error:
            raise ValueError("untrusted governance attestation key_id") from error
        encoded = attestation.get("signature")
        if not isinstance(encoded, str) or not encoded:
            raise ValueError("governance attestation requires signature")
        try:
            signature = b64decode(encoded, validate=True)
            payload = canonical_bundle(bundle)
            public_key.verify(signature, payload)
        except (ValueError, InvalidSignature) as error:
            raise ValueError("governance bundle signature is invalid") from error
        return VerifiedAttestation(
            algorithm=ATTESTATION_ALGORITHM,
            key_id=key_id,
            signature=encoded,
            public_key=public_key,
            payload=payload,
        )