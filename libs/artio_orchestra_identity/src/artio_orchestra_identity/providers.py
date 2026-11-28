from datetime import datetime, timedelta
from typing import Any, Callable, Mapping, Optional, Protocol
from uuid import uuid4

from artio_orchestra_identity.models import IdentityLease, IdentityRequest


class IdentityProvider(Protocol):
    @property
    def scheme(self) -> str:
        ...

    def mint(self, request: IdentityRequest, issued_at: datetime) -> IdentityLease:
        ...

    def renew(self, lease: IdentityLease, increment_seconds: int, renewed_at: datetime) -> IdentityLease:
        ...

    def revoke(self, lease: IdentityLease) -> None:
        ...


class ReferenceIdentityProvider:
    """Lease scaffold for platform-native workload identity references."""

    def __init__(self, scheme: str, validator: Optional[Callable[[str], None]] = None) -> None:
        if not scheme.strip() or ":" in scheme:
            raise ValueError("provider scheme must be a non-empty URI scheme")
        self._scheme = scheme
        self._validator = validator or self._validate_reference

    @property
    def scheme(self) -> str:
        return self._scheme

    def mint(self, request: IdentityRequest, issued_at: datetime) -> IdentityLease:
        if not request.identity_ref.startswith(self.scheme + ":"):
            raise ValueError(
                "identity reference {} does not use {}".format(
                    request.identity_ref, self.scheme
                )
            )
        self._validator(request.identity_ref)
        return IdentityLease(
            lease_id=str(uuid4()),
            provider=self.scheme,
            credential_handle=request.identity_ref,
            target_environment_id=request.target_environment_id,
            project_id=request.project_id,
            agent_id=request.agent_id,
            issued_at=issued_at,
            expires_at=issued_at + timedelta(seconds=request.ttl_seconds),
            scopes=(
                "environment:{}".format(request.target_environment_id),
                "project:{}".format(request.project_id),
                "agent:{}".format(request.agent_id),
            ),
        )

    def renew(self, lease: IdentityLease, increment_seconds: int, renewed_at: datetime) -> IdentityLease:
        """Re-issue the lease envelope for the same identity reference.

        Reference leases carry no Artio Orchestra-minted secret: the platform exchanges
        the reference for short-lived credentials itself. Renewal therefore
        extends the lease window under the same handle instead of producing a
        new opaque token.
        """
        if not 60 <= increment_seconds <= 3600:
            raise ValueError("identity renewal seconds must be between 60 and 3600")
        return IdentityLease(
            lease_id=str(uuid4()),
            provider=lease.provider,
            credential_handle=lease.credential_handle,
            target_environment_id=lease.target_environment_id,
            project_id=lease.project_id,
            agent_id=lease.agent_id,
            issued_at=renewed_at,
            expires_at=renewed_at + timedelta(seconds=increment_seconds),
            scopes=lease.scopes,
        )

    def revoke(self, lease: IdentityLease) -> None:
        raise ValueError(
            "{} reference leases are bound to the platform trust plane and "
            "cannot be revoked by Artio Orchestra; rotate or remove the underlying "
            "workload identity binding instead".format(self.scheme)
        )

    @staticmethod
    def _validate_reference(identity_ref: str) -> None:
        value = identity_ref.partition(":")[2].strip()
        if not value or any(character.isspace() or ord(character) < 32 for character in value):
            raise ValueError("identity reference must contain a non-empty safe handle")


def _validate_spiffe(identity_ref: str) -> None:
    value = identity_ref.partition(":")[2].strip()
    if not value.startswith("//") or any(character.isspace() for character in value):
        raise ValueError("SPIFFE identity reference must use spiffe:// URI form")


class ManagedIdentityProvider(ReferenceIdentityProvider):
    """Adapter for an injected cloud or SPIFFE identity client.

    The client contract is deliberately small so cloud SDKs remain optional:
    ``mint(reference, ttl_seconds, scopes)``, ``renew(handle, increment)`` and
    ``revoke(handle)`` each return provider-specific opaque handles or metadata.
    """

    def __init__(self, scheme: str, client: Any, validator: Optional[Callable[[str], None]] = None) -> None:
        if client is None:
            raise ValueError("{} identity client is required".format(scheme))
        super().__init__(scheme, validator=validator)
        self._client = client

    def mint(self, request: IdentityRequest, issued_at: datetime) -> IdentityLease:
        self._validate_request(request)
        response = self._client.mint(
            request.identity_ref,
            request.ttl_seconds,
            self._scopes(request),
        )
        return self._lease_from_response(request, issued_at, response)

    def renew(self, lease: IdentityLease, increment_seconds: int, renewed_at: datetime) -> IdentityLease:
        if not 60 <= increment_seconds <= 3600:
            raise ValueError("identity renewal seconds must be between 60 and 3600")
        response = self._client.renew(lease.credential_handle, increment_seconds)
        expires_at = self._expiration(response, renewed_at, increment_seconds)
        if expires_at > renewed_at + timedelta(seconds=increment_seconds):
            raise RuntimeError("provider returned a renewal beyond the requested TTL")
        return IdentityLease(
            lease_id=str(uuid4()),
            provider=lease.provider,
            credential_handle=self._handle(response),
            target_environment_id=lease.target_environment_id,
            project_id=lease.project_id,
            agent_id=lease.agent_id,
            issued_at=renewed_at,
            expires_at=expires_at,
            scopes=lease.scopes,
        )

    def revoke(self, lease: IdentityLease) -> None:
        self._client.revoke(lease.credential_handle)

    def _validate_request(self, request: IdentityRequest) -> None:
        if not request.identity_ref.startswith(self.scheme + ":"):
            raise ValueError("identity reference does not use {}".format(self.scheme))
        self._validator(request.identity_ref)

    @staticmethod
    def _scopes(request: IdentityRequest):
        return (
            "environment:{}".format(request.target_environment_id),
            "project:{}".format(request.project_id),
            "agent:{}".format(request.agent_id),
        )

    def _lease_from_response(self, request: IdentityRequest, issued_at: datetime, response: Mapping[str, Any]) -> IdentityLease:
        if not isinstance(response, Mapping):
            raise RuntimeError("{} identity client returned no response".format(self.scheme))
        expires_at = self._expiration(response, issued_at, request.ttl_seconds)
        if expires_at > issued_at + timedelta(seconds=request.ttl_seconds):
            raise RuntimeError("provider returned a lease beyond the requested TTL")
        return IdentityLease(
            lease_id=str(uuid4()),
            provider=self.scheme,
            credential_handle=self._handle(response),
            target_environment_id=request.target_environment_id,
            project_id=request.project_id,
            agent_id=request.agent_id,
            issued_at=issued_at,
            expires_at=expires_at,
            scopes=self._scopes(request),
        )

    @staticmethod
    def _handle(response: Mapping[str, Any]) -> str:
        handle = str(response.get("credential_handle", "")).strip()
        if not handle or any(character.isspace() or ord(character) < 32 for character in handle):
            raise RuntimeError("identity client returned an unsafe credential handle")
        return handle

    @staticmethod
    def _expiration(response: Mapping[str, Any], issued_at: datetime, requested_seconds: int) -> datetime:
        value = response.get("expires_at")
        if isinstance(value, datetime):
            if value.tzinfo is None:
                raise RuntimeError("identity provider expiration must be timezone-aware")
            return value
        try:
            duration = int(response.get("expires_in", requested_seconds))
        except (TypeError, ValueError) as error:
            raise RuntimeError("identity provider expiration is invalid") from error
        if duration < 1:
            raise RuntimeError("identity provider expiration must be positive")
        return issued_at + timedelta(seconds=duration)


def cloud_identity_providers():
    return (
        ReferenceIdentityProvider("irsa"),
        ReferenceIdentityProvider("gke-wi"),
        ReferenceIdentityProvider("azure-wi"),
        ReferenceIdentityProvider("spiffe", validator=_validate_spiffe),
    )


def native_identity_providers(clients: Mapping[str, Any]):
    return (
        ManagedIdentityProvider("irsa", clients["irsa"]),
        ManagedIdentityProvider("gke-wi", clients["gke-wi"]),
        ManagedIdentityProvider("azure-wi", clients["azure-wi"]),
        ManagedIdentityProvider("spiffe", clients["spiffe"], validator=_validate_spiffe),
    )
