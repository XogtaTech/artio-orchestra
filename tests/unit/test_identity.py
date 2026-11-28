from datetime import datetime, timedelta, timezone

import pytest

from artio_orchestra_identity import IdentityRequest, workload_identity_broker


NOW = datetime(2026, 7, 28, 16, 0, tzinfo=timezone.utc)


def request(identity_ref: str = "irsa:finance-runner") -> IdentityRequest:
    return IdentityRequest(
        identity_ref=identity_ref,
        target_environment_id="prod-eks",
        project_id="finance",
        agent_id="finance-agent-a",
        ttl_seconds=600,
    )


def test_broker_returns_short_lived_scoped_opaque_handle() -> None:
    broker = workload_identity_broker(clock=lambda: NOW)

    lease = broker.mint(request(), authorizer=lambda candidate: True)

    assert lease.provider == "irsa"
    assert lease.credential_handle == "irsa:finance-runner"
    assert lease.issued_at == NOW
    assert lease.expires_at == NOW + timedelta(minutes=10)
    assert lease.scopes == (
        "environment:prod-eks",
        "project:finance",
        "agent:finance-agent-a",
    )
    assert lease.is_expired(NOW + timedelta(minutes=9)) is False
    assert lease.is_expired(NOW + timedelta(minutes=10)) is True
    assert lease.audit_handle.startswith("irsa:")
    assert "finance-runner" not in lease.audit_handle
    assert (
        broker.mint(request(), authorizer=lambda candidate: True).audit_handle
        == lease.audit_handle
    )
    assert broker.mint(
        request("irsa:other-runner"), authorizer=lambda candidate: True
    ).audit_handle != lease.audit_handle
    assert lease.remaining_seconds(NOW + timedelta(minutes=9, seconds=30)) == 30


def test_broker_rejects_unauthorized_or_unknown_provider() -> None:
    broker = workload_identity_broker(clock=lambda: NOW)

    with pytest.raises(PermissionError, match="not delegated"):
        broker.mint(request(), authorizer=lambda candidate: False)

    with pytest.raises(ValueError, match="no identity provider"):
        broker.mint(request("unknown:identity"), authorizer=lambda candidate: True)


def test_cloud_reference_providers_validate_provider_specific_handles() -> None:
    broker = workload_identity_broker(clock=lambda: NOW)

    assert broker.mint(
        request("spiffe://cluster/ns/finance/sa/runner"),
        authorizer=lambda candidate: True,
    ).provider == "spiffe"

    with pytest.raises(ValueError, match="SPIFFE"):
        broker.mint(request("spiffe:finance-runner"), authorizer=lambda candidate: True)

    with pytest.raises(ValueError, match="safe handle"):
        broker.mint(request("irsa:finance runner"), authorizer=lambda candidate: True)


def test_reference_lease_renewal_reissues_envelope_under_same_handle() -> None:
    later = NOW + timedelta(minutes=9)
    clock = [NOW]
    broker = workload_identity_broker(clock=lambda: clock[0])
    lease = broker.mint(request(), authorizer=lambda candidate: True)
    clock[0] = later

    renewed = broker.renew(lease, 300)

    assert renewed.lease_id != lease.lease_id
    assert renewed.credential_handle == lease.credential_handle
    assert renewed.provider == "irsa"
    assert renewed.scopes == lease.scopes
    assert renewed.issued_at == later
    assert renewed.expires_at == later + timedelta(minutes=5)
    with pytest.raises(ValueError, match="between 60 and 3600"):
        broker.renew(lease, 30)
    with pytest.raises(ValueError, match="trust plane"):
        broker.revoke(renewed)


class NativeClient:
    def __init__(self):
        self.calls = []

    def mint(self, identity_ref, ttl_seconds, scopes):
        self.calls.append(("mint", identity_ref, ttl_seconds, scopes))
        return {"credential_handle": "opaque-token-1", "expires_in": 300}

    def renew(self, handle, increment_seconds):
        self.calls.append(("renew", handle, increment_seconds))
        return {"credential_handle": "opaque-token-2", "expires_in": increment_seconds}

    def revoke(self, handle):
        self.calls.append(("revoke", handle))


def test_native_provider_clients_mint_renew_and_revoke_opaque_leases() -> None:
    clients = {name: NativeClient() for name in ("irsa", "gke-wi", "azure-wi", "spiffe")}
    broker = workload_identity_broker(clock=lambda: NOW, native_clients=clients)

    lease = broker.mint(request(), authorizer=lambda candidate: True)
    renewed = broker.renew(lease, 600)
    broker.revoke(renewed)

    assert lease.credential_handle == "opaque-token-1"
    assert lease.expires_at == NOW + timedelta(minutes=5)
    assert renewed.credential_handle == "opaque-token-2"
    assert renewed.expires_at == NOW + timedelta(minutes=10)
    assert clients["irsa"].calls[0][0] == "mint"
    assert clients["irsa"].calls[-2:] == [
        ("renew", "opaque-token-1", 600),
        ("revoke", "opaque-token-2"),
    ]


def test_native_provider_rejects_provider_lease_longer_than_request() -> None:
    class UnsafeClient(NativeClient):
        def mint(self, identity_ref, ttl_seconds, scopes):
            return {"credential_handle": "opaque-token", "expires_in": ttl_seconds + 1}

    clients = {name: NativeClient() for name in ("irsa", "gke-wi", "azure-wi", "spiffe")}
    clients["irsa"] = UnsafeClient()
    broker = workload_identity_broker(clock=lambda: NOW, native_clients=clients)

    with pytest.raises(RuntimeError, match="beyond"):
        broker.mint(request(), authorizer=lambda candidate: True)


@pytest.mark.parametrize("ttl", [59, 3601])
def test_request_rejects_unsafe_lease_duration(ttl: int) -> None:
    with pytest.raises(ValueError, match="between 60 and 3600"):
        IdentityRequest(
            identity_ref="irsa:finance-runner",
            target_environment_id="prod-eks",
            project_id="finance",
            agent_id="finance-agent-a",
            ttl_seconds=ttl,
        )
