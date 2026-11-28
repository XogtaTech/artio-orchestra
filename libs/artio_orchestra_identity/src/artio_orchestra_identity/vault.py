from dataclasses import dataclass, field
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import Any, Mapping
from uuid import uuid4

from artio_orchestra_identity.models import IdentityLease, IdentityRequest


@dataclass(frozen=True)
class VaultCredentials:
    lease_id: str
    data: Mapping[str, Any] = field(repr=False)
    lease_duration_seconds: int = 0
    renewable: bool = False

    def __post_init__(self) -> None:
        if not self.lease_id.strip():
            raise ValueError("Vault credential lease_id is required")
        if self.lease_duration_seconds < 0:
            raise ValueError("Vault credential lease duration cannot be negative")


class VaultIdentityProvider:
    scheme = "vault"

    def __init__(self, client: Any) -> None:
        self._client = client

    def mint(self, request: IdentityRequest, issued_at: datetime) -> IdentityLease:
        path = self._path(request.identity_ref)
        response = self._client.read(
            path=path,
            wrap_ttl="{}s".format(request.ttl_seconds),
        )
        if not isinstance(response, Mapping):
            raise RuntimeError("Vault returned no wrapped credential response")
        wrap_info = response.get("wrap_info")
        if not isinstance(wrap_info, Mapping):
            raise RuntimeError("Vault response did not contain wrap_info")
        token = str(wrap_info.get("token", "")).strip()
        if not token:
            raise RuntimeError("Vault response did not contain a wrapping token")
        creation_path = str(wrap_info.get("creation_path", "")).strip()
        if creation_path != path:
            raise RuntimeError("Vault wrapping response path does not match identity")
        ttl_seconds = _positive_int(wrap_info.get("ttl"), "Vault wrapping TTL")
        if ttl_seconds > request.ttl_seconds:
            raise RuntimeError("Vault wrapping TTL exceeds requested identity TTL")
        return IdentityLease(
            lease_id=str(uuid4()),
            provider=self.scheme,
            credential_handle="vault-wrap:{}".format(token),
            target_environment_id=request.target_environment_id,
            project_id=request.project_id,
            agent_id=request.agent_id,
            issued_at=issued_at,
            expires_at=issued_at + timedelta(seconds=ttl_seconds),
            scopes=(
                "environment:{}".format(request.target_environment_id),
                "project:{}".format(request.project_id),
                "agent:{}".format(request.agent_id),
                "vault-path:{}".format(path),
            ),
        )

    def renew(self, lease: IdentityLease, increment_seconds: int, renewed_at: datetime) -> IdentityLease:
        raise ValueError("Vault leases renew after unwrap through VaultCredentialResolver")

    def revoke(self, lease: IdentityLease) -> None:
        raise ValueError("Vault leases revoke after unwrap through VaultCredentialResolver")

    @staticmethod
    def _path(identity_ref: str) -> str:
        scheme, separator, path = identity_ref.partition(":")
        normalized = path.strip().strip("/")
        if scheme != "vault" or not separator or not normalized:
            raise ValueError("Vault identity reference must be vault:<credential-path>")
        if any(part in {".", ".."} for part in normalized.split("/")):
            raise ValueError("Vault credential path cannot contain traversal segments")
        return normalized


class VaultCredentialResolver:
    def __init__(self, client: Any) -> None:
        self._client = client

    def unwrap(self, credential_handle: str) -> VaultCredentials:
        token = self._token(credential_handle)
        response = self._client.sys.unwrap(token)
        if not isinstance(response, Mapping):
            raise RuntimeError("Vault returned no unwrapped credentials")
        data = response.get("data")
        if not isinstance(data, Mapping) or not data:
            raise RuntimeError("Vault unwrapped response contained no credential data")
        lease_id = str(response.get("lease_id", "")).strip()
        if not lease_id:
            raise RuntimeError("Vault unwrapped credentials contained no lease_id")
        duration = _nonnegative_int(
            response.get("lease_duration", 0), "Vault credential lease duration"
        )
        return VaultCredentials(
            lease_id=lease_id,
            data=MappingProxyType(dict(data)),
            lease_duration_seconds=duration,
            renewable=bool(response.get("renewable", False)),
        )

    def renew(self, credentials: VaultCredentials, increment_seconds: int) -> int:
        if not credentials.renewable:
            raise ValueError("Vault credential lease is not renewable")
        if increment_seconds <= 0:
            raise ValueError("Vault renewal increment must be positive")
        response = self._client.sys.renew_lease(
            credentials.lease_id,
            increment=increment_seconds,
        )
        if not isinstance(response, Mapping):
            raise RuntimeError("Vault returned no lease renewal response")
        return _positive_int(
            response.get("lease_duration"), "Vault renewed lease duration"
        )

    def revoke(self, credentials: VaultCredentials) -> None:
        self._client.sys.revoke_lease(credentials.lease_id)

    @staticmethod
    def _token(credential_handle: str) -> str:
        prefix = "vault-wrap:"
        if not credential_handle.startswith(prefix):
            raise ValueError("Vault credential handle must use vault-wrap scheme")
        token = credential_handle[len(prefix) :].strip()
        if not token:
            raise ValueError("Vault credential handle is empty")
        return token


def _positive_int(value: Any, name: str) -> int:
    result = _nonnegative_int(value, name)
    if result == 0:
        raise RuntimeError("{} must be positive".format(name))
    return result


def _nonnegative_int(value: Any, name: str) -> int:
    if isinstance(value, bool):
        raise RuntimeError("{} must be an integer".format(name))
    try:
        result = int(value)
    except (TypeError, ValueError) as error:
        raise RuntimeError("{} must be an integer".format(name)) from error
    if result < 0:
        raise RuntimeError("{} cannot be negative".format(name))
    return result
