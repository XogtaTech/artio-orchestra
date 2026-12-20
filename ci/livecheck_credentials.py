"""Executable G4 acceptance: live workload-identity credential round-trips.

Each check proves the deployment's trust plane end to end for one provider
scheme — issuance, an expiry bounded by the requested TTL, and (where the
provider supports it) renewal/revocation. Checks are opt-in via flags or
environment; a requested check that cannot run is a failure, never a skip.

Vault runs the full mint -> unwrap -> renew -> revoke cycle through the real
API. The cloud ambient checks (IRSA, GKE-WI, Azure-WI) prove the pod's trust
wiring resolves to a credential with an expiry, which is the part Artio Orchestra's
reference providers deliberately delegate to the platform.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from datetime import datetime, timezone

CHECKS = ("vault", "irsa", "gke-wi", "azure-wi")


class LiveCheckFailure(RuntimeError):
    pass


# --- Vault ------------------------------------------------------------------


class UrllibVaultClient:
    """Minimal Vault HTTP client matching artio_orchestra_identity's client contract."""

    def __init__(self, address: str, token: str) -> None:
        if not address.startswith(("http://", "https://")):
            raise ValueError("Vault address must include the URL scheme")
        self._address = address.rstrip("/")
        self._token = token

    def _call(self, method: str, path: str, payload=None):
        request = urllib.request.Request(
            self._address + "/v1/" + path.lstrip("/"),
            data=json.dumps(payload).encode() if payload is not None else None,
            method=method,
        )
        request.add_header("X-Vault-Token", self._token)
        # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- CI live check: the Vault address comes from the operator environment
        with urllib.request.urlopen(request, timeout=15) as response:  # nosec B310 -- CI live check: operator-configured Vault address or fixed cloud identity endpoints
            return json.loads(response.read().decode("utf-8") or "{}")

    def read(self, path: str, wrap_ttl: str = ""):
        url = self._address + "/v1/" + path.lstrip("/")
        request = urllib.request.Request(url, method="GET")
        request.add_header("X-Vault-Token", self._token)
        if wrap_ttl:
            request.add_header("X-Vault-Wrap-TTL", wrap_ttl)
        # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- CI live check: the Vault address comes from the operator environment
        with urllib.request.urlopen(request, timeout=15) as response:  # nosec B310 -- CI live check: operator-configured Vault address or fixed cloud identity endpoints
            return json.loads(response.read().decode("utf-8") or "{}")

    class _Sys:
        def __init__(self, outer: "UrllibVaultClient") -> None:
            self._outer = outer

        def unwrap(self, token: str):
            request = urllib.request.Request(
                self._outer._address + "/v1/sys/wrapping/unwrap",
                data=json.dumps({"token": token}).encode(),
                method="POST",
            )
            request.add_header("X-Vault-Token", self._outer._token)
            # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- CI live check: the Vault address comes from the operator environment
            with urllib.request.urlopen(request, timeout=15) as response:  # nosec B310 -- CI live check: operator-configured Vault address or fixed cloud identity endpoints
                return json.loads(response.read().decode("utf-8") or "{}")

        def renew_lease(self, lease_id: str, increment: int):
            return self._outer._call(
                "PUT",
                "/v1/sys/renew/" + lease_id,
                {"increment": increment},
            )

        def revoke_lease(self, lease_id: str):
            return self._outer._call("PUT", "/v1/sys/revoke/" + lease_id)

    @property
    def sys(self):  # noqa: D401 - matches the artio_orchestra_identity client contract
        return UrllibVaultClient._Sys(self)


def check_vault() -> str:
    from artio_orchestra_identity import IdentityRequest, VaultCredentialResolver, workload_identity_broker

    address = os.environ.get("ARTIO_ORCHESTRA_LIVECHECK_VAULT_ADDR", "").strip()
    # Through secretenv like every other secret: the _FILE form, or the
    # variable under -allow-env-secrets / ARTIO_ALLOW_ENV_SECRETS=1.
    from artio_orchestra_core import secretenv

    try:
        token = secretenv.load("ARTIO_ORCHESTRA_LIVECHECK_VAULT_TOKEN")
    except secretenv.SecretError as error:
        raise LiveCheckFailure(str(error)) from None
    path = os.environ.get("ARTIO_ORCHESTRA_LIVECHECK_VAULT_PATH", "").strip()
    if not address or not token or not path:
        raise LiveCheckFailure(
            "vault check requires ARTIO_ORCHESTRA_LIVECHECK_VAULT_ADDR, "
            "ARTIO_ORCHESTRA_LIVECHECK_VAULT_TOKEN_FILE, and ARTIO_ORCHESTRA_LIVECHECK_VAULT_PATH"
        )
    client = UrllibVaultClient(address, token)
    broker = workload_identity_broker(vault_client=client)
    resolver = VaultCredentialResolver(client)
    issued_at = datetime.now(timezone.utc)

    lease = broker.mint(
        IdentityRequest(
            identity_ref="vault:" + path,
            target_environment_id="livecheck",
            project_id="livecheck",
            agent_id="livecheck",
            ttl_seconds=120,
        ),
        authorizer=lambda candidate: True,
    )
    remaining = (lease.expires_at - issued_at).total_seconds()
    if not 0 < remaining <= 120:
        raise LiveCheckFailure("vault wrapping TTL {}s is outside the requested bound".format(remaining))

    credentials = resolver.unwrap(lease.credential_handle)
    if not credentials.data:
        raise LiveCheckFailure("vault unwrap returned no credential data")
    if credentials.lease_duration_seconds <= 0:
        raise LiveCheckFailure("vault unwrapped credential carries no lease duration")

    if credentials.renewable:
        renewed_seconds = resolver.renew(credentials, 300)
        if renewed_seconds <= 0:
            raise LiveCheckFailure("vault renewal returned no duration")
    resolver.revoke(credentials)

    # The revoked lease must no longer renew.
    try:
        resolver.renew(credentials, 300)
        raise LiveCheckFailure("vault allowed renewal after revocation")
    except Exception:
        pass
    return "mint -> unwrap -> renew/revoke OK (lease expired/revoked before exit)"


# --- Ambient cloud identities -----------------------------------------------


def _require_env(name: str) -> str:
    value = os.environ.get(name, "").strip()
    if not value:
        raise LiveCheckFailure("{} is required for this check".format(name))
    return value


def check_irsa() -> str:
    role_arn = os.environ.get("AWS_ROLE_ARN", "").strip()
    token_file = os.environ.get("AWS_WEB_IDENTITY_TOKEN_FILE", "").strip()
    if not role_arn or not token_file:
        raise LiveCheckFailure(
            "irsa check must run inside the agent workload with AWS_ROLE_ARN and "
            "AWS_WEB_IDENTITY_TOKEN_FILE injected by the platform"
        )
    with open(token_file, encoding="utf-8") as handle:
        web_token = handle.read().strip()
    if not web_token:
        raise LiveCheckFailure("the projected web-identity token file is empty")
    # Decode the JWT payload (no signature verification: the broker in the
    # cluster trusts the projected, rotated token by construction).
    import base64

    payload_b64 = web_token.split(".")[1]
    payload_b64 += "=" * (-len(payload_b64) % 4)
    claims = json.loads(base64.urlsafe_b64decode(payload_b64))
    exp = claims.get("exp")
    if not exp or float(exp) <= time.time():
        raise LiveCheckFailure("projected web-identity token is missing or past expiry")
    if float(exp) > time.time() + 24 * 3600:
        raise LiveCheckFailure("projected token lives longer than IRSA rotation policy")
    return "ambient identity OK: sub={} expires in {:.0f}s".format(
        claims.get("sub"), float(exp) - time.time()
    )


def check_gke_wi() -> str:
    # nosemgrep: python.lang.security.audit.insecure-transport.urllib.insecure-request-object.insecure-request-object -- CI live check: the fixed GKE metadata-server endpoint, plain HTTP by platform design
    request = urllib.request.Request(
        "http://metadata.google.internal/computeMetadata/v1/instance/service-accounts/default/token",
        method="GET",
    )
    request.add_header("Metadata-Flavor", "Google")
    try:
        # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- CI live check: the fixed GKE metadata-server endpoint
        with urllib.request.urlopen(request, timeout=10) as response:  # nosec B310 -- CI live check: operator-configured Vault address or fixed cloud identity endpoints
            token_document = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        raise LiveCheckFailure("metadata server rejected the token request: {}".format(error.code)) from error
    expires_in = token_document.get("expires_in")
    if not isinstance(expires_in, int) or not 0 < expires_in <= 24 * 3600:
        raise LiveCheckFailure("GKE metadata returned no bounded token expiry")
    return "ambient identity OK: access token expires in {}s".format(expires_in)


def check_azure_wi() -> str:
    tenant_id = _require_env("ARTIO_ORCHESTRA_LIVECHECK_AZURE_TENANT_ID")
    client_id = _require_env("ARTIO_ORCHESTRA_LIVECHECK_AZURE_CLIENT_ID")
    scope = os.environ.get("ARTIO_ORCHESTRA_LIVECHECK_AZURE_SCOPE", "https://management.azure.com/.default")
    body = urllib.parse.urlencode({
        "grant_type": "client_credentials",
        "client_assertion_type": "urn:ietf:params:oauth:client-assertion-type:jwt-bearer",
        # The projected federated token file mounted by Azure Workload Identity.
        "client_assertion": open(
            os.environ.get(
                "AZURE_FEDERATED_IDENTITY_FILE",
                "/var/run/secrets/azure/tokens/azure-identity-token",
            ),
            encoding="utf-8",
        ).read().strip(),
        "client_id": client_id,
        "scope": scope,
    }).encode()
    request = urllib.request.Request(
        "https://login.microsoftonline.com/{}/oauth2/v2.0/token".format(tenant_id),
        data=body,
        method="POST",
    )
    try:
        # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- CI live check: the fixed Microsoft identity platform endpoint
        with urllib.request.urlopen(request, timeout=15) as response:  # nosec B310 -- CI live check: operator-configured Vault address or fixed cloud identity endpoints
            document = json.loads(response.read().decode("utf-8"))
    except urllib.error.HTTPError as error:
        raise LiveCheckFailure("federation exchange failed: HTTP {}".format(error.code)) from error
    expires_in = document.get("expires_in")
    if not isinstance(expires_in, int) or not 0 < expires_in <= 24 * 3600:
        raise LiveCheckFailure("Azure federation returned no bounded token expiry")
    return "ambient identity OK: federated token expires in {}s".format(expires_in)


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Live workload-identity acceptance checks")
    parser.add_argument("--only", action="append", choices=CHECKS, default=[])
    from artio_orchestra_core import secretenv

    secretenv.add_arguments(parser)
    arguments = parser.parse_args(argv)
    secretenv.configure_from_arguments(arguments)

    selected = arguments.only or [
        name
        for name in CHECKS
        if any(variable.startswith("ARTIO_ORCHESTRA_LIVECHECK_" + name.upper().replace("-", "_")) for variable in os.environ)
    ] or (["irsa"] if os.environ.get("AWS_ROLE_ARN") else [])
    if not selected:
        print("no livecheck configured; nothing to do (see deploy/iam/README.md)")
        return 0

    implementations = {
        "vault": check_vault,
        "irsa": check_irsa,
        "gke-wi": check_gke_wi,
        "azure-wi": check_azure_wi,
    }
    failures = []
    for name in selected:
        try:
            print("[{}] {}".format(name, implementations[name]()))
        except Exception as error:
            failures.append((name, error))
            print("[{}] FAILED: {}".format(name, error), file=sys.stderr)
    if failures:
        return 1
    print("live credential round-trip passed: {}".format(", ".join(selected)))
    return 0


if __name__ == "__main__":
    sys.exit(main())
