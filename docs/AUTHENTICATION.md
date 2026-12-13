# Authentication and trust

What Artio Orchestra verifies itself, and what it takes on trust from whatever
sits in front of it. Read this before exposing the Master API to anything other
than an operations network. Who may change what, once a caller is known, is in
[AUTHORIZATION.md](AUTHORIZATION.md).

Orchestra has no login flow of its own, no user store and no identity provider.
It either verifies a signed token issued by somebody else, or it believes
headers set by somebody else. Which one is chosen by `ARTIO_ORCHESTRA_AUTH_MODE`.

## Operators: the Master API

| Mode | How the caller is identified | What Orchestra verifies | What it trusts |
|---|---|---|---|
| `jwks` (Helm chart default) | `Authorization: Bearer <RS256 JWT>` | The RS256 signature against keys fetched from `ARTIO_ORCHESTRA_OIDC_JWKS_URL` (cached, default 300 s, refetched at once for an unknown `kid`); `iss` and `aud` (both required in this mode); `exp` and `nbf` when the token carries them; a non-empty `sub`; a non-empty project claim | The issuer: whoever holds its signing key decides `sub`, the project list and the roles |
| `jwt` | `Authorization: Bearer <HS256 JWT>` | The HS256 signature with the shared secret `ARTIO_ORCHESTRA_OIDC_HMAC_SECRET`; `iss` and `aud` only if configured; `exp`/`nbf` when present; `sub`; a project claim | Everyone holding the shared secret, who can mint any identity |
| `header` (default outside the chart) | `X-Artio-Orchestra-Operator-ID`, `X-Artio-Orchestra-Project-ID`, `X-Artio-Orchestra-Operator-Roles` | Nothing. The headers are read as written | Everything. Any caller who can reach the port is whoever the headers say |

Details that follow from the code (`master/src/artio_orchestra_master/auth.py`,
`api.py`):

- **Claims read from a token.** Subject from `sub`. Projects from `projects`,
  `project` or `project_id`, first non-empty wins; `*` means every project.
  Roles from `roles`, `role`, `groups` or `group`, first non-empty wins,
  matched case-insensitively.
- **Token lifetime is the issuer's job.** A token with no `exp` is accepted.
  Configure the identity provider to always issue one.
- **The JWKS URL is fetched with a 5 s timeout.** The Helm chart refuses a
  non-HTTPS URL; a deployment that sets the environment variable directly is
  not checked.
- **Header mode gives every caller the write role.** The `operator` role is
  always present, so anyone who sets an operator ID may define jobs, schedule
  them and request runs in the project they name. The administrator role is
  only granted from the roles header when `ARTIO_ORCHESTRA_HEADER_TRUST=true`
  says an ingress strips that header from clients and sets it from an
  authenticated identity (see AUTHORIZATION.md). Orchestra cannot check that
  assertion.
- **Unauthenticated paths.** `/health/live`, `/health/ready`, `/metrics`,
  `/ui-config.js` and the console's static `/assets/` are served without
  authentication. `/metrics` carries counters, not job data; put it behind the
  network policy you use for other scrape targets.
- **The operator console has no OIDC flow.** In `jwt`/`jwks` mode a proxy in
  front must inject the bearer token (`window.__ARTIO_ORCHESTRA_API_TOKEN__`);
  in header mode it sends the headers itself.
- **TLS is not terminated by Orchestra.** Uvicorn listens on plain HTTP; TLS is
  the ingress's job.

Every mutation, accepted or refused, is written to `operator_audit_records`
with the authenticated subject, project, method, path and status, and is
readable per project at `GET /projects/{project_id}/audit`. Under header mode
that subject is whatever the caller wrote.

**Production:** use `jwks` with `ARTIO_ORCHESTRA_OIDC_ISSUER` and
`ARTIO_ORCHESTRA_OIDC_AUDIENCE` set, and an identity provider that always sets
`exp`. Use `header` only behind a proxy that authenticates the caller and
overwrites all three headers, or on a single-user development machine.

## Workloads: the identity broker

When the Master dispatches a job it resolves the job's `runtime_identity_ref`
through the identity broker (`libs/artio_orchestra_identity`). What the broker
checks is the same for every scheme:

- The reference names a known scheme: `irsa:`, `gke-wi:`, `azure-wi:`,
  `spiffe:` or `vault:`.
- The project may use that identity in that target environment: the
  environment's own identity, or one an administrator delegated with a grant.
  Anything else is refused before anything is published.
- The lease is scoped to the environment, project and agent, is timezone-aware,
  and is bounded in time.

What happens next depends on the scheme:

| Scheme | What Orchestra does | Who actually issues the credential |
|---|---|---|
| `vault:` | With an `hvac`-compatible client injected, reads the path with response wrapping and dispatches only the single-use wrapping token (`vault-wrap:…`); the secret path is not in the message | Vault |
| `irsa:`, `gke-wi:`, `azure-wi:` | **Pass-through.** Validates the reference and dispatches it unchanged. No STS `AssumeRoleWithWebIdentity`, no GCP or Azure token exchange, no cloud SDK call | The platform: the EKS service account, GKE or Azure workload identity bound to the pod that runs the job |
| `spiffe:` | **Pass-through**, as above | The SPIFFE workload API on the node |

A native client may be injected per scheme
(`workload_identity_broker(native_clients=...)`) to mint, renew and revoke real
provider credentials; none is shipped. For the pass-through schemes, the
security of a job's cloud access therefore rests on the cloud-side trust policy
(`deploy/iam/` documents each provider's) and on Kubernetes binding the right
service account to the right pod. Orchestra decides *which* identity a job may
ask for; the platform decides what that identity can do.

For each lease the Master logs `identity lease issued` with the dispatch's
message ID, project, environment, agent, provider, expiry and the lease's
`identity_audit_handle` — a truncated SHA-256 of the credential handle, never
the handle itself. `ci/livecheck_credentials.py` runs credential round-trips
against real IAM per environment; it is not run in CI.

## Master and Agents

Master and Agents talk over Kafka, or over PostgreSQL in postgres-transport
mode. Neither carries a per-message signature for work dispatches: an Agent
acts on what it reads from its project's topic. Isolation is the broker's:
production clients require `SASL_SSL` with SCRAM credentials and a trusted CA,
and the Strimzi chart provisions literal per-project ACLs. A principal that can
write to a project's work topic can make that project's Agent run a job.
Governance evidence travelling the other way is Ed25519-signed and verified by
the Master against the key bound to the outcome's source.

## Not provided

- **Terraform or other infrastructure-as-code.** `deploy/terraform/` contains
  a README only. Clusters, Kafka, PostgreSQL, IAM roles and DNS are provisioned
  by the deployment.
- **A login page, user store, SCIM or session management.**
- **Native cloud credential exchange** for IRSA, GKE and Azure workload
  identity or SPIFFE (see above).
- **mTLS between Master and Agents** beyond what the Kafka or PostgreSQL
  connection provides.
