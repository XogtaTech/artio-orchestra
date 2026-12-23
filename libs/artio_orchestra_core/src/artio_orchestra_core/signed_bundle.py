"""A governance bundle with what it takes to check its signature again.

``SignedBundle`` is what the Master keeps for each bundle it accepted: the
exact bytes the Agent signed, the signature, and the public key it verified
with, copied in so that a later key rotation cannot take it away. ``encode``
writes it as a self-contained JSON file and ``verify_file`` checks such a file
offline.

The file carries the public key, so a signature that matches it shows only
that the file agrees with itself: anyone can make a key, sign and embed it.
``verify_file`` therefore needs the signer's key, or its fingerprint, from
somewhere other than the file.
"""

import hashlib
import json
from base64 import b64decode
from dataclasses import dataclass, fields
from typing import Any, Dict, Mapping, Optional

from cryptography.exceptions import InvalidSignature
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PublicKey

from artio_orchestra_core.governance_attestation import ATTESTATION_ALGORITHM, VerifiedAttestation


SIGNED_BUNDLE_FORMAT = "artio-orchestra-signed-bundle-v1"
_RECORDED_FIELDS = (
    "project_id", "tenant_id", "run_id", "attempt_id", "correlation_id",
    "native_run_id", "agent_id", "recorded_at",
)
_FIELDS = frozenset((
    "format", "recorded", "attestation", "public_key", "bundle_sha256", "signed_payload",
))


class SignedBundleError(ValueError):
    """The signature does not verify, or what it needs is missing or altered."""


@dataclass(frozen=True)
class SignedBundle:
    project_id: str
    tenant_id: str
    run_id: str
    attempt_id: str
    correlation_id: str
    native_run_id: str
    agent_id: str
    algorithm: str
    key_id: str
    key_fingerprint: str
    public_key_pem: str
    signature: str
    bundle_sha256: str
    signed_payload: str
    recorded_at: str

    @classmethod
    def from_attestation(cls, verified: VerifiedAttestation, **recorded: str) -> "SignedBundle":
        return cls(
            algorithm=verified.algorithm,
            key_id=verified.key_id,
            key_fingerprint=public_key_fingerprint(verified.public_key),
            public_key_pem=public_key_pem(verified.public_key),
            signature=verified.signature,
            bundle_sha256=hashlib.sha256(verified.payload).hexdigest(),
            # canonical_bundle escapes everything outside ASCII, so the text
            # is the signed bytes exactly.
            signed_payload=verified.payload.decode("ascii"),
            **recorded,
        )

    @classmethod
    def from_record(cls, record: Mapping[str, Any]) -> "SignedBundle":
        """From a database row or an archived record."""
        return cls(**{field.name: record[field.name] for field in fields(cls)})

    def check(self) -> None:
        """Verify the signature against the key recorded beside it.

        This finds an altered record. It does not show who signed; see
        ``verify_file``.
        """
        key = _load_public_key(self.public_key_pem)
        if public_key_fingerprint(key) != self.key_fingerprint:
            raise SignedBundleError("the recorded public key does not match its fingerprint")
        _check_signature(self, key)


def public_key_pem(key: Ed25519PublicKey) -> str:
    return key.public_bytes(
        serialization.Encoding.PEM, serialization.PublicFormat.SubjectPublicKeyInfo
    ).decode("ascii")


def public_key_fingerprint(key: Ed25519PublicKey) -> str:
    """``sha256:`` and the SHA-256 of the key's DER SubjectPublicKeyInfo.

    ``openssl pkey -pubin -in key.pem -outform DER | openssl dgst -sha256``
    prints the same digest.
    """
    der = key.public_bytes(
        serialization.Encoding.DER, serialization.PublicFormat.SubjectPublicKeyInfo
    )
    return "sha256:" + hashlib.sha256(der).hexdigest()


def encode(record: SignedBundle) -> bytes:
    document = {
        "format": SIGNED_BUNDLE_FORMAT,
        "recorded": {name: getattr(record, name) for name in _RECORDED_FIELDS},
        "attestation": {
            "algorithm": record.algorithm,
            "key_id": record.key_id,
            "signature": record.signature,
        },
        "public_key": {"fingerprint": record.key_fingerprint, "pem": record.public_key_pem},
        "bundle_sha256": record.bundle_sha256,
        "signed_payload": record.signed_payload,
    }
    return (json.dumps(document, indent=2, ensure_ascii=True) + "\n").encode("ascii")


def decode(data: bytes) -> SignedBundle:
    try:
        document = json.loads(data.decode("utf-8"), object_pairs_hook=_unique_keys)
    except (UnicodeDecodeError, json.JSONDecodeError, RecursionError) as error:
        raise SignedBundleError("the file is not JSON") from error
    if not isinstance(document, dict) or document.get("format") != SIGNED_BUNDLE_FORMAT:
        raise SignedBundleError("the file is not a {} file".format(SIGNED_BUNDLE_FORMAT))
    if not document.get("attestation") or not _mapping(document, "attestation").get("signature"):
        raise SignedBundleError("the file carries no signature")
    if set(document) != _FIELDS:
        raise SignedBundleError("the file's fields are not those of the format")
    recorded = _mapping(document, "recorded")
    attestation = _mapping(document, "attestation")
    public_key = _mapping(document, "public_key")
    return SignedBundle(
        algorithm=_text(attestation, "algorithm"),
        key_id=_text(attestation, "key_id"),
        signature=_text(attestation, "signature"),
        key_fingerprint=_text(public_key, "fingerprint"),
        public_key_pem=_text(public_key, "pem"),
        bundle_sha256=_text(document, "bundle_sha256"),
        signed_payload=_text(document, "signed_payload"),
        **{name: _text(recorded, name, empty=True) for name in _RECORDED_FIELDS},
    )


def verify_file(
    data: bytes,
    public_key: Optional[bytes] = None,
    key_fingerprint: Optional[str] = None,
) -> SignedBundle:
    """Verify an exported file against a key the caller trusts already.

    ``public_key`` is the signer's PEM; ``key_fingerprint`` is its fingerprint,
    and then the key in the file is used only if it has that fingerprint. One
    of them is required.
    """
    if (public_key is None) == (key_fingerprint is None):
        raise SignedBundleError(
            "supply the signer's public key or its fingerprint, obtained separately from the file"
        )
    record = decode(data)
    record.check()
    if public_key is not None:
        trusted = public_key_fingerprint(_load_public_key(public_key))
    else:
        trusted = _fingerprint(key_fingerprint)
    if record.key_fingerprint != trusted:
        raise SignedBundleError(
            "the file was signed with key {}, not the trusted key {}".format(
                record.key_fingerprint, trusted
            )
        )
    return record


def _check_signature(record: SignedBundle, key: Ed25519PublicKey) -> None:
    if record.algorithm != ATTESTATION_ALGORITHM:
        raise SignedBundleError("unsupported signature algorithm")
    try:
        payload = record.signed_payload.encode("ascii")
    except UnicodeEncodeError as error:
        raise SignedBundleError("the signed payload has been altered: it is not ASCII") from error
    if hashlib.sha256(payload).hexdigest() != record.bundle_sha256:
        raise SignedBundleError("the signed payload does not match its SHA-256 digest")
    try:
        key.verify(b64decode(record.signature, validate=True), payload)
    except (ValueError, InvalidSignature) as error:
        raise SignedBundleError("the signature does not verify") from error
    # The names beside the payload are not signed. Those the payload also
    # carries must agree with it, so a file cannot be relabelled.
    try:
        bundle = json.loads(payload)
    except json.JSONDecodeError as error:
        raise SignedBundleError("the signed payload is not a JSON bundle") from error
    if not isinstance(bundle, dict):
        raise SignedBundleError("the signed payload is not a JSON bundle")
    for name in ("project_id", "native_run_id"):
        # Stripped as the importer strips them.
        if str(bundle.get(name)).strip() != getattr(record, name).strip():
            raise SignedBundleError("the recorded {} is not the signed bundle's".format(name))
    for event in bundle.get("evidence_events") or ():
        if not isinstance(event, dict) or event.get("correlation_id") != record.correlation_id:
            raise SignedBundleError("the recorded correlation_id is not the signed bundle's")


def _load_public_key(pem) -> Ed25519PublicKey:
    try:
        key = serialization.load_pem_public_key(pem.encode("utf-8") if isinstance(pem, str) else pem)
    except Exception as error:  # cryptography raises several types for a bad PEM
        raise SignedBundleError("the public key is not a PEM public key") from error
    if not isinstance(key, Ed25519PublicKey):
        raise SignedBundleError("the public key is not an Ed25519 key")
    return key


def _fingerprint(value: str) -> str:
    digest = value.strip().lower()
    digest = digest[len("sha256:"):] if digest.startswith("sha256:") else digest
    if len(digest) != 64 or set(digest) - set("0123456789abcdef"):
        raise SignedBundleError("a key fingerprint is sha256: and 64 hexadecimal digits")
    return "sha256:" + digest


def _unique_keys(pairs) -> Dict[str, Any]:
    document = dict(pairs)
    if len(document) != len(pairs):
        raise SignedBundleError("the file repeats a JSON field")
    return document


def _mapping(document: Mapping[str, Any], name: str) -> Mapping[str, Any]:
    value = document.get(name)
    if not isinstance(value, dict):
        raise SignedBundleError("the file's {} is not an object".format(name))
    return value


def _text(document: Mapping[str, Any], name: str, empty: bool = False) -> str:
    value = document.get(name)
    if not isinstance(value, str) or not (value or empty):
        raise SignedBundleError("the file has no {}".format(name))
    return value
