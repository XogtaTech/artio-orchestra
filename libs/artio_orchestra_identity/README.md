# libs/artio_orchestra_identity — ② delegation & credential minting

The ② delegation chain in code. **Keystone still being designed** — scaffold now,
finalize when the runtime-identity doc lands.

## What to build here
- Master-side minting of **short-lived, scoped** credentials/tokens for a Child
  management identity → runtime account, scoped to a Target Environment.
- Pluggable **cloud identity providers**: IRSA (EKS), Workload Identity (GKE),
  Azure AD Workload Identity (AKS), Vault/SPIFFE (on-prem).
- `runtime_identity_ref` resolution: from Target Environment, overridable per job.

Refs: artio-orchestra-fundamentals-sketches ②, artio-orchestra-runtime-launch § Target Environment.

## Implemented identity providers

`artio_orchestra_identity` defines typed identity requests, short-lived scoped leases, a
provider protocol, authorization hooks, and provider routing for `irsa:`,
`gke-wi:`, `azure-wi:`, `vault:`, and `spiffe:` references. The Master dispatcher
uses this broker for every dispatch. Environment-default references are allowed;
job overrides require a persisted delegation grant.

The current reference providers return opaque workload-identity handles and
lease metadata only for IRSA, GKE Workload Identity, Azure Workload Identity,
Vault fallback, and SPIFFE. Each cloud reference is validated before minting;
SPIFFE requires `spiffe://` URI form and all reference handles reject empty,
whitespace, and control-character payloads. They do not mint, store, or
transport credentials. Leases expose a stable hashed `audit_handle` and
remaining-TTL calculation without exposing the credential handle in audit data.

Vault has an opt-in concrete provider. Supply an authenticated, `hvac`-compatible
client through `workload_identity_broker(vault_client=...)`; Artio Orchestra itself does
not construct the client or accept a static Vault token. A `vault:<path>`
identity causes Vault to read the dynamic credential endpoint with response
wrapping enabled. The Master dispatches only a `vault-wrap:<token>` handle whose
TTL cannot exceed the requested identity lease and whose creation path must
match the authorized identity path.

At the execution boundary, `VaultCredentialResolver` unwraps that single-use
handle through an injected Vault client and returns `VaultCredentials`. Secret
data is excluded from the object's representation. The resolver also renews
renewable dynamic leases and revokes leases by ID. Callers must revoke in a
`finally` path and must not log, persist, or place `VaultCredentials.data` in
outcomes. `SchedulerApplication` and `OutcomeConsumerApplication` accept an
injected Vault-enabled broker so scheduled, manual, and rerun dispatches use the
same policy.

For direct Agent `LOCAL_POD` execution, `VaultFileCredentialSessionFactory`
automates unwrap and cleanup. It delivers credentials through a mode-`0600` JSON
file on a private directory, exposes only the file path to the runtime, reuses
the session across resumable polls, and revokes and removes it on completion or
driver failure. `AgentApplication` accepts the factory as an injected dependency.

Response-wrapping handles are short-lived bearer values. Kafka topics carrying
dispatches therefore require TLS, strict project/agent ACLs, and retention no
longer than operational replay requirements. The wrapper is not a substitute
for those controls.

The Master's dispatcher logs every lease it issues (`identity lease issued`,
logger `artio-orchestra.master.dispatcher`) with its `audit_handle`, provider,
expiry, project, environment and agent; that log line is the audit record of
which identity a dispatch carried. There is no separate audit sink.

Not provided: concrete cloud-provider SDK integrations (IRSA, GKE and Azure
workload identity and SPIFFE references are passed through for the platform to
exchange), remote-client credential factories, Airflow worker
shared-volume/sidecar delivery, rotation scheduling, and revocation recovery
after abrupt process or node failure. See `docs/AUTHENTICATION.md`. Reference-provider lease renewal is performed
by re-minting; provider-native refresh and revocation callbacks are not claimed
by this package.

Native provider clients can be injected through `workload_identity_broker` with
`native_clients` keyed by `irsa`, `gke-wi`, `azure-wi`, and `spiffe`. The client
contract is intentionally small: mint a scoped handle, renew a handle, and
revoke a handle. The broker rejects non-timezone-aware or overlong provider
expirations and never logs or serializes the provider response. This keeps cloud
SDKs optional while making the lifecycle executable and testable with provider
integration clients.
