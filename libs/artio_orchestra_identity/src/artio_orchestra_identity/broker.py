from datetime import datetime, timezone
from typing import Any, Callable, Dict, Iterable, Optional

from artio_orchestra_identity.models import IdentityLease, IdentityRequest
from artio_orchestra_identity.providers import (
    IdentityProvider,
    ReferenceIdentityProvider,
    cloud_identity_providers,
    native_identity_providers,
)
from artio_orchestra_identity.vault import VaultIdentityProvider


Authorizer = Callable[[IdentityRequest], bool]
Clock = Callable[[], datetime]


class IdentityBroker:
    def __init__(
        self,
        providers: Iterable[IdentityProvider],
        clock: Optional[Clock] = None,
    ) -> None:
        self._providers: Dict[str, IdentityProvider] = {}
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        for provider in providers:
            if provider.scheme in self._providers:
                raise ValueError("duplicate identity provider: {}".format(provider.scheme))
            self._providers[provider.scheme] = provider

    def mint(self, request: IdentityRequest, authorizer: Authorizer) -> IdentityLease:
        if not authorizer(request):
            raise PermissionError(
                "identity {} is not delegated to environment {}".format(
                    request.identity_ref, request.target_environment_id
                )
            )
        scheme = request.identity_ref.partition(":")[0]
        try:
            provider = self._providers[scheme]
        except KeyError as error:
            raise ValueError("no identity provider for scheme: {}".format(scheme)) from error
        issued_at = self._clock()
        if issued_at.tzinfo is None:
            raise ValueError("identity broker clock must be timezone-aware")
        return provider.mint(request, issued_at)

    def renew(self, lease: IdentityLease, increment_seconds: int) -> IdentityLease:
        try:
            provider = self._providers[lease.provider]
        except KeyError as error:
            raise ValueError("no identity provider for scheme: {}".format(lease.provider)) from error
        renewed_at = self._clock()
        if renewed_at.tzinfo is None:
            raise ValueError("identity broker clock must be timezone-aware")
        return provider.renew(lease, increment_seconds, renewed_at)

    def revoke(self, lease: IdentityLease) -> None:
        try:
            provider = self._providers[lease.provider]
        except KeyError as error:
            raise ValueError("no identity provider for scheme: {}".format(lease.provider)) from error
        provider.revoke(lease)


def workload_identity_broker(
    clock: Optional[Clock] = None,
    vault_client: Any = None,
    native_clients: Optional[Dict[str, Any]] = None,
    exchange_provider: Optional[IdentityProvider] = None,
) -> IdentityBroker:
    providers = (
        native_identity_providers(native_clients)
        if native_clients is not None
        else cloud_identity_providers()
    )
    return IdentityBroker(
        providers=(
            *providers,
            (
                VaultIdentityProvider(vault_client)
                if vault_client is not None
                else ReferenceIdentityProvider("vault")
            ),
            *((exchange_provider,) if exchange_provider is not None else ()),
        ),
        clock=clock,
    )
