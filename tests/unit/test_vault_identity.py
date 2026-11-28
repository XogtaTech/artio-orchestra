from datetime import datetime, timedelta, timezone

import pytest

from artio_orchestra_identity import (
    IdentityRequest,
    VaultCredentialResolver,
    VaultIdentityProvider,
    workload_identity_broker,
)


NOW = datetime(2026, 7, 29, 15, 0, tzinfo=timezone.utc)


class FakeVaultSys:
    def __init__(self) -> None:
        self.unwrapped = []
        self.renewed = []
        self.revoked = []

    def unwrap(self, token):
        self.unwrapped.append(token)
        return {
            "lease_id": "database/creds/finance/lease-1",
            "lease_duration": 300,
            "renewable": True,
            "data": {"username": "v-finance", "password": "dynamic-secret"},
        }

    def renew_lease(self, lease_id, increment):
        self.renewed.append((lease_id, increment))
        return {"lease_duration": increment}

    def revoke_lease(self, lease_id):
        self.revoked.append(lease_id)


class FakeVaultClient:
    def __init__(self, wrap_ttl=300, creation_path="database/creds/finance") -> None:
        self.wrap_ttl = wrap_ttl
        self.creation_path = creation_path
        self.reads = []
        self.sys = FakeVaultSys()

    def read(self, *, path, wrap_ttl):
        self.reads.append((path, wrap_ttl))
        return {
            "wrap_info": {
                "token": "single-use-wrapping-token",
                "ttl": self.wrap_ttl,
                "creation_path": self.creation_path,
            }
        }


def request(identity_ref="vault:database/creds/finance") -> IdentityRequest:
    return IdentityRequest(
        identity_ref=identity_ref,
        target_environment_id="onprem-prod",
        project_id="finance",
        agent_id="finance-agent-a",
        ttl_seconds=600,
    )


def test_vault_provider_mints_response_wrapped_handle() -> None:
    service = FakeVaultClient()
    broker = workload_identity_broker(clock=lambda: NOW, vault_client=service)

    lease = broker.mint(request(), authorizer=lambda candidate: True)

    assert service.reads == [("database/creds/finance", "600s")]
    assert lease.provider == "vault"
    assert lease.credential_handle == "vault-wrap:single-use-wrapping-token"
    assert lease.expires_at == NOW + timedelta(minutes=5)
    assert lease.scopes == (
        "environment:onprem-prod",
        "project:finance",
        "agent:finance-agent-a",
        "vault-path:database/creds/finance",
    )
    assert "dynamic-secret" not in lease.credential_handle
    assert "single-use-wrapping-token" not in repr(lease)


def test_vault_resolver_unwraps_renews_and_revokes_dynamic_lease() -> None:
    service = FakeVaultClient()
    resolver = VaultCredentialResolver(service)

    credentials = resolver.unwrap("vault-wrap:single-use-wrapping-token")

    assert service.sys.unwrapped == ["single-use-wrapping-token"]
    assert credentials.lease_id == "database/creds/finance/lease-1"
    assert credentials.data == {
        "username": "v-finance",
        "password": "dynamic-secret",
    }
    assert credentials.renewable is True
    assert "dynamic-secret" not in repr(credentials)
    with pytest.raises(TypeError):
        credentials.data["password"] = "changed"
    assert resolver.renew(credentials, 180) == 180
    resolver.revoke(credentials)
    assert service.sys.renewed == [(credentials.lease_id, 180)]
    assert service.sys.revoked == [credentials.lease_id]


@pytest.mark.parametrize(
    "identity_ref",
    ["vault:", "vault:/../secret", "irsa:finance"],
)
def test_vault_provider_rejects_invalid_credential_path(identity_ref) -> None:
    with pytest.raises(ValueError, match="Vault"):
        VaultIdentityProvider(FakeVaultClient()).mint(request(identity_ref), NOW)


def test_vault_provider_rejects_mismatched_wrapping_path() -> None:
    provider = VaultIdentityProvider(
        FakeVaultClient(creation_path="database/creds/other")
    )

    with pytest.raises(RuntimeError, match="does not match"):
        provider.mint(request(), NOW)


def test_vault_provider_rejects_excessive_wrapping_ttl() -> None:
    provider = VaultIdentityProvider(FakeVaultClient(wrap_ttl=601))

    with pytest.raises(RuntimeError, match="exceeds"):
        provider.mint(request(), NOW)


def test_vault_reference_provider_remains_default_without_client() -> None:
    lease = workload_identity_broker(clock=lambda: NOW).mint(
        request(), authorizer=lambda candidate: True
    )

    assert lease.credential_handle == "vault:database/creds/finance"
