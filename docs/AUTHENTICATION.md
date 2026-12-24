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
| `jwks` (Helm chart default) | `Authorization: Bearer <RS256 JWT>` | The RS256 signature against keys fetched from `ARTIO_ORCHESTRA_OIDC_JWKS_URL` (cached, default 300 s; an unknown `kid` triggers at most one refetch per `ARTIO_ORCHESTRA_OIDC_JWKS_MIN_REFRESH_SECONDS`, default 60 s, see below); `iss` and `aud` (both required in this mode); `exp` (required) and `nbf` (when present); a non-empty `sub`; a non-empty project claim | The issuer: whoever holds its signing key decides `sub`, the project list and the roles |
| `jwt` | `Authorization: Bearer <HS256 JWT>` | The HS256 signature with the shared secret `ARTIO_ORCHESTRA_OIDC_HMAC_SECRET` (read from the file `ARTIO_ORCHESTRA_OIDC_HMAC_SECRET_FILE` names); `iss` and `aud` only if configured; `exp` (required) and `nbf` (when present); `sub`; a project claim | Everyone holding the shared secret, who can mint any identity |
| `header` (default outside the chart) | `X-Artio-Orchestra-Operator-ID`, `X-Artio-Orchestra-Project-ID`, `X-Artio-Orchestra-Operator-Roles` | That the connection comes from an address in `ARTIO_ORCHESTRA_TRUSTED_PROXIES`; any other peer is refused with 401 before a header is read. The headers themselves are read as written | The proxies listed: whatever authenticates the caller and sets the headers. Anything that can connect from a listed address is whoever the headers say |

Details that follow from the code (`master/src/artio_orchestra_master/auth.py`,
`api.py`):

- **Claims read from a token.** Subject from `sub`. Projects from `projects`,
  `project` or `project_id`, first non-empty wins; `*` means every project.
  Roles from `roles`, `role`, `groups` or `group`, first non-empty wins,
  matched case-insensitively.
- **The JWKS is fetched at most once a minute, off the event loop.** A token
  whose `kid` is not in the cached key set makes the Master refetch the JWKS,
  but only when the last fetch started at least
  `ARTIO_ORCHESTRA_OIDC_JWKS_MIN_REFRESH_SECONDS` ago (default 60; chart
  `master.auth.jwksMinRefreshSeconds`). Inside that interval such a token is
  refused (`token signing key is unknown`) without a fetch, so unauthenticated
  callers cannot make the Master fetch from the identity provider once per
  request. One fetch runs at a time; a request that would need a second one
  while it runs is refused the same way. Token checks run in a worker thread,
  so a slow identity provider never blocks other requests. A failed refresh
  keeps the last good key set and is retried after the interval, but only
  until that set is `ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS` old
  (default 3600, an hour; never less than the cache lifetime, at most 604800,
  seven days; `inf`, `nan`, 0 or a negative value is refused at startup): past that
  every token is refused (`OIDC signing keys are unavailable`) until a
  refresh succeeds, so a key the identity provider has revoked is not trusted
  for as long as its endpoint is down. A JWKS document larger than 1 MiB is
  refused. A newly rotated key is accepted at the latest one interval after
  the first token that uses it.
- **The revocation window.** Only keys from the last successful fetch verify
  tokens. A key the identity provider removes from its JWKS is therefore
  still trusted for at most `ARTIO_ORCHESTRA_OIDC_JWKS_CACHE_SECONDS`
  (default 300; chart `master.auth.jwksCacheSeconds`) while refreshes work,
  and for at most `ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS` (default
  3600) while they fail. `/metrics` reports
  `artio_orchestra_oidc_jwks_age_seconds` (the age of the key set in use),
  `artio_orchestra_oidc_jwks_cache_seconds` and
  `artio_orchestra_oidc_jwks_max_stale_seconds`; alert when the age passes
  the cache lifetime, which means refreshes are failing. Shorten either
  setting to shorten the window; a token already issued stays valid until
  its own `exp` regardless.
- **The JWKS URL and the issuer are https.** `ARTIO_ORCHESTRA_OIDC_JWKS_URL`
  and `ARTIO_ORCHESTRA_OIDC_ISSUER` must be `https://` URLs; the Master
  refuses to start otherwise. Plain `http` is accepted only to a loopback
  address (`127.0.0.0/8`, `::1`, `localhost`) and only with
  `ARTIO_ALLOW_LOOPBACK_HTTP=1`, for development, which logs a warning. A
  redirect is followed only to where the URL itself could point: never from
  https to http. The same rule holds for Orchestra's own identity issuer URL
  (`ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL`) and the identity-exchange
  endpoints.
- **The key set is checked.** A JWKS that lists two signing keys under one
  `kid` is refused whole (the last good set stays in use), rather than one
  key silently replacing the other. RSA keys shorter than 2048 bits are
  ignored, so a token signed with one is refused as `token signing key is
  unknown`.
- **Every token must expire, within a day.** A token without an `exp`
  claim is refused (`token exp claim is required`), as is one whose `exp` is
  not a finite number, has passed, or is more than 24 hours away (the
  pentest presented `exp` = Infinity and the year 33658). `nbf` and `iat`,
  when present, are finite numbers too; an `iat` more than five minutes
  ahead of the Master's clock is refused. There is no setting to accept
  tokens without an expiry; a token that never expires is valid for ever
  once it leaks.
- **A token is three JSON objects' worth of segments.** The header and the
  payload must each decode to a JSON object; an array, a string, a number,
  `null`, or the non-JSON constants `NaN` and `Infinity` make it
  `malformed bearer token`, answered 401 (such a token made the Master
  answer 500 before).
- **Header mode needs a list of trusted proxies.** With
  `ARTIO_ORCHESTRA_AUTH_MODE=header`, `ARTIO_ORCHESTRA_TRUSTED_PROXIES` must
  name the IP addresses or CIDR networks (comma- or space-separated, e.g.
  `10.42.0.0/16,127.0.0.1/32`) of the proxies that authenticate callers and set
  the identity headers. The Master refuses to start when it is unset or empty,
  or when an entry is not an address or network. Entries are parsed
  strictly: one with host bits set (`127.0.0.1/0`, `10.20.3.4/16`) is
  refused, naming the network that was probably meant, rather than read
  leniently as a wider network (`127.0.0.1/0` used to mean `0.0.0.0/0`,
  trust everyone). A `/0` network (`0.0.0.0/0`, `::/0`) is refused unless
  `ARTIO_ORCHESTRA_TRUSTED_PROXIES_ALLOW_ANY=1` says that is meant. A request whose peer address
  is outside the list gets 401 on every authenticated path, whatever headers it
  carries (IPv4-mapped IPv6 peers are matched as IPv4; a peer with no IP
  address, such as a Unix socket, is never trusted). In the Helm chart this is
  `master.auth.trustedProxies`, which the chart's schema requires under
  `mode: header`. The variable is ignored under `jwt` and `jwks`.
- **The peer address is the connection's own.** The check uses the address
  the ASGI server reports. Uvicorn rewrites that from `X-Forwarded-For` when
  the connection comes from `FORWARDED_ALLOW_IPS` (by default 127.0.0.1), so
  the image and the Helm chart run it with `--no-proxy-headers`. A deployment
  that starts uvicorn itself should do the same, or a client that can reach
  it through a listed address could choose the address that is checked.
  `kubectl port-forward` connections arrive in the pod from loopback, so a
  port-forward-only deployment lists `127.0.0.1/32` (and `::1/128`); a
  single-user machine where the API binds loopback lists the same.
- **The JWKS URL is fetched with a 5 s timeout.** The Helm chart refuses a
  non-HTTPS URL, and so does the Master itself (see above).
- **Header mode gives every caller the write role.** The `operator` role is
  always present, so anyone who can send through a trusted proxy and sets an
  operator ID may define jobs, schedule them and request runs in the project
  they name. The proxy has to overwrite the headers, not pass on the client's. The administrator role is
  only granted from the roles header when `ARTIO_ORCHESTRA_HEADER_TRUST=true`
  says an ingress strips that header from clients and sets it from an
  authenticated identity (see AUTHORIZATION.md). Orchestra cannot check that
  assertion.
- **Unauthenticated paths.** `/health/live`, `/health/ready`, `/metrics`,
  `/ui-config.js`, the console's static `/assets/` and, when the identity
  issuer is published here, `/.well-known/openid-configuration` and
  `/.well-known/jwks.json` are served without
  authentication, and in header mode without the trusted-proxy check, so
  probes and scrapers need not be listed. `/health/ready` names any store that
  failed its check. `/metrics` carries counters, not job data, but under the
  PostgreSQL transport its bus-lag series are labelled with topic and consumer
  group names, which include project and Agent IDs; put it behind the network
  policy you use for other scrape targets. `GET /calendar-presets` checks no
  project: it lists the built-in business-calendar presets, which are the same
  for every caller.
- **The operator console has no OIDC flow.** In `jwt`/`jwks` mode a proxy in
  front must inject the bearer token (`window.__ARTIO_ORCHESTRA_API_TOKEN__`);
  in header mode it sends the headers itself.
- **TLS is not terminated by Orchestra.** Uvicorn listens on plain HTTP; TLS is
  the ingress's job.

Every mutation, accepted or refused, is written to `operator_audit_records`
with the authenticated subject, project, method, path and status, and is
readable per project at `GET /projects/{project_id}/audit`. Each project's
records are hash-chained; `artio-orchestra audit-log verify` checks them
([retention.md](retention.md#operator-audit-log)). Under header mode
that subject is whatever the trusted proxy forwarded.

**Production:** use `jwks` with `ARTIO_ORCHESTRA_OIDC_ISSUER` and
`ARTIO_ORCHESTRA_OIDC_AUDIENCE` set. Use `header` only behind a proxy that
authenticates the caller and overwrites all three headers, with
`ARTIO_ORCHESTRA_TRUSTED_PROXIES` naming that proxy and nothing else that
untrusted callers can send through, or on a single-user development machine
with the API bound to loopback and `ARTIO_ORCHESTRA_TRUSTED_PROXIES=127.0.0.1/32,::1/128`.

## Workloads: the identity broker

When the Master dispatches a job it resolves the job's `runtime_identity_ref`
through the identity broker (`libs/artio_orchestra_identity`). What the broker
checks is the same for every scheme:

- The reference names a known scheme: `irsa:`, `gke-wi:`, `azure-wi:`,
  `spiffe:`, `vault:`, or `oidc-exchange:` when the identity exchange is
  configured.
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
| `oidc-exchange:<profile>` | Checks the profile allows the environment and project, signs a short-lived RS256 OIDC token for the run (`sub` = project/job, `aud` per cloud, `run_id`), and dispatches it. The Agent presents it to the cloud's token service immediately before the run and writes the returned credentials to the run's 0600 files | AWS STS (`AssumeRoleWithWebIdentity`), Google STS + IAM Credentials, or Microsoft Entra, trusting Orchestra's issuer. See [design/identity-exchange.md](design/identity-exchange.md); tested against fakes, not live clouds |

A native client may be injected per scheme
(`workload_identity_broker(native_clients=...)`) to mint, renew and revoke real
provider credentials; none is shipped. The identity exchange is the shipped
native path, under its own scheme; it is off unless
`ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_FILE` (Master) and
`ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED` (Agent) turn it on. When the
issuer is published from the Master API, `/.well-known/openid-configuration`
and `/.well-known/jwks.json` are served without authentication (public keys
only). For the pass-through schemes, the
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
- **Native cloud credential exchange for `irsa:`, `gke-wi:`, `azure-wi:` or
  `spiffe:`** — those stay pass-through; use `oidc-exchange:` for an exchange
  Orchestra performs (see above).
- **mTLS between Master and Agents** beyond what the Kafka or PostgreSQL
  connection provides.
