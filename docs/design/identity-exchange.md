# Native cloud credential exchange

Status: implemented, **tested against fakes only**. No AWS, Google Cloud or
Azure account was available while this was built, so no exchange has been run
against a real cloud. The fakes are modelled on each provider's documented
request and response shapes (see [Testing](#testing)); validating a profile
against the real cloud is the deployment's first step.

## What it does

A job (or its environment) names `oidc-exchange:<profile>` as its runtime
identity. For every run, Orchestra mints short-lived, least-privilege cloud
credentials for exactly that run, without Orchestra holding any long-lived
cloud secret:

- **AWS** — STS `AssumeRoleWithWebIdentity`: role ARN, session name = run id,
  duration, optional session policy, and optional session tags `project`,
  `job`, `run`.
- **GCP** — Workload Identity Federation: Security Token Service token
  exchange for a federated token, then IAM Credentials `generateAccessToken`
  to impersonate a service account with the profile's scopes and lifetime.
- **Azure** — Microsoft Entra workload identity federation: client-credentials
  grant on the v2 token endpoint with the run's token as the client assertion,
  for a tenant, application (client) id and `.default` scope.

The token the clouds verify is an OIDC token **Orchestra issues** (a minimal
issuer: RS256, short TTL, discovery and JWKS documents), or, per profile, an
**upstream token** already on the Agent (for example its projected
Kubernetes service-account token).

A fourth provider, **`artio-vault`**, is not an exchange: the token Orchestra
signs is itself the run's credential for the Artio vaults (Artio Custody and
Artio Keyring), delivered to the run as a file; see
[Vault workload tokens](#vault-workload-tokens-artio-vault).

Before this change the broker was pass-through for every scheme but `vault:`.
`irsa:`, `gke-wi:`, `azure-wi:` and `spiffe:` are unchanged and remain
pass-through; `oidc-exchange:` is new and opt-in.

## Out of scope

- **Credential refresh.** A run gets one set of credentials. AWS sessions last
  `duration_seconds` (up to the role's maximum, at most 12 h), GCP access
  tokens `lifetime_seconds` (1 h unless the organisation allows up to 12 h),
  Entra tokens whatever Entra issues (typically 60–90 min, not requestable).
  A run that outlives its credentials fails at the cloud; the Agent logs a
  warning when a job's timeout is longer than the credentials' life, and a run
  that failed after they had expired says so in its error. The same holds for
  a vault workload token, which lasts an hour at most, counted from the
  dispatch: see [A run longer than its token](#a-run-longer-than-its-token).
- **Revocation.** None of the three APIs lets the holder revoke what it was
  issued. The bound is expiry; see [cloud-side controls](#cloud-side-controls).
- **REMOTE execution.** Exchanged credentials are delivered as files to a
  `LOCAL_POD` run. Managed runtimes (EMR, Dataproc, Databricks…) keep using
  their own identity; the Master refuses to dispatch an `oidc-exchange:`
  identity for a REMOTE job, so a managed runtime is never handed the token.
- **Creating the cloud-side trust.** OIDC providers, roles, workload identity
  pools and federated credentials are created by the deployment
  (`deploy/iam/`), as before.
- **Other providers** (OCI, Alibaba, Vault JWT auth). The handle format is
  versioned so they can be added.
- **Live tests against real clouds** (no accounts; see above).

## Actors and trust boundaries

| Component | Holds | Trusts |
|---|---|---|
| Master scheduler / outcome-consumer | The issuer's RSA **signing key** (file from a Secret); the profile file | The registry's delegation grants; the profile file |
| Master API | The issuer's **public keys** only | — (serves them unauthenticated) |
| Bus (Kafka / PostgreSQL), dispatch outbox | The dispatched handle: the run's signed token, valid for `token_ttl_seconds` | — |
| Agent | Exchanged credentials, in memory and in the run's 0600 files, for the run's duration | Its endpoint allowlist and token-file allowlist |
| Cloud token service | — | The issuer's JWKS, and its own trust policy: issuer + audience + subject (+ tags) |

## Threat model

Assets: the signing key; the per-run token while unexpired; the exchanged
credentials; the integrity of "which job gets which cloud identity".

| Threat | Mitigation |
|---|---|
| A job obtains another job's cloud identity by naming its profile | Two gates before anything is signed: the existing delegation grant (`is_identity_granted`: the environment's own identity or an administrator's grant) and the profile's own `environments` (required) and `projects` allowlists. The cloud side is a third gate: the trust policy must pin `sub` (`<project>/<job>` or `<project>`). |
| Someone reads the token from the bus, outbox, dead-letter topic or a log | The token is a bearer credential until it expires: default TTL 300 s (60–3600). It is audience-bound to one cloud and, through the trust policy, to one role / service account / application; the exchange it describes is inside the signed token, so editing the handle to name another role breaks the signature. Orchestra never logs it (audit records carry its `jti`). Upstream-token profiles put no token on the bus at all. Whoever can read a project's work topic can already observe its dispatches; whoever can write to it can already make its Agent run anything (see AUTHENTICATION.md, "Master and Agents"). |
| Exchanged credentials leak through Orchestra | They never reach the Master, the bus or a database: the Agent exchanges immediately before the run and writes them only to a 0700 directory of 0600 files (the chart puts it on a memory-backed volume), removed when the run ends, success or failure. They are not put in environment variables, not logged, not in error messages (provider error text is redacted of anything JWT-shaped), not in the outcome. The token stays on the Agent's in-memory plan (a spot-preemption fallback re-exchanges with it) but is not passed to the job. |
| The Agent is tricked into sending a token somewhere else | The Agent posts only to an endpoint allowlist: the public AWS STS, Google STS / IAM Credentials and Microsoft login hosts on 443, plus origins listed in `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ALLOWED_ENDPOINTS`. Plain HTTP only to loopback. Redirects are not followed (a redirect would replay the form). Upstream token files are read only if listed in `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_TOKEN_FILES`. |
| Signing-key compromise | Anyone with the key can mint tokens for every profile the cloud trusts. The key is mounted only into the two dispatching containers (mode 0400), never the API; rotate by publishing the next public key alongside the current one, switching the signing key, then removing the old public key. Clouds cache JWKS; allow for it. |
| Forged or substituted JWKS | The clouds fetch JWKS over HTTPS from the issuer URL. Publishing is the deployment's: from the Master API (`/.well-known/...`, behind TLS at the ingress) or statically (`python -m artio_orchestra_identity.oidc_issuer publish`). Whoever controls the issuer URL controls trust. |
| Over-broad cloud permissions | Least privilege is configured, not inferred: one role / service account / application per profile, an optional AWS session policy, GCP scopes, Entra `.default` scope of one resource. Session tags let AWS policies condition on project/job/run. |
| Replay after the run | Tokens expire in minutes; cloud credentials expire on their own. AWS session names and GCP/Entra audit logs carry the run id / subject for attribution. |

## Flows

### Dispatch (Master)

1. The scheduler or outcome-consumer dispatches a job whose
   `runtime_identity_ref` (or environment's) is `oidc-exchange:<profile>`.
2. The broker runs the delegation-grant check (unchanged). Refused: nothing is
   signed or published.
3. `ExchangeIdentityProvider` looks up the profile, checks the target
   environment and project against it, and builds the exchange description
   (provider, profile, project, job, run id, attempt id, environment, agent,
   and the provider's parameters).
4. `token_source: orchestra` (default): it signs a token —

   | Claim | Value |
   |---|---|
   | `iss` | `ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL` |
   | `sub` | `<project>/<job>`, or `<project>` with `subject: project` |
   | `aud` | the profile's `audience`; default `sts.amazonaws.com`, `https:` + the GCP provider resource name, `api://AzureADTokenExchange` |
   | `iat`, `nbf`, `exp` | now, now, now + min(`token_ttl_seconds`, lease TTL) |
   | `jti` | random UUID (logged) |
   | `project`, `job`, `run_id`, `attempt_id`, `environment`, `agent` | the run |
   | `artio_exchange` | the exchange description |
   | `https://aws.amazon.com/tags` | AWS with `session_tags: true` only: `principal_tags` `project`, `job`, `run` |

   Header: `alg` RS256, `kid` = the key's RFC 7638 thumbprint. The handle is
   `oidc-exchange:jwt:<token>`.

   `token_source: file:<path>`: no token is signed. The handle is
   `oidc-exchange:spec:<base64url JSON>` carrying the description, the token
   path and a `not_after`.
5. The lease (expiry = token expiry) is logged as before with its hashed
   handle, and the dispatch goes to the outbox / bus.

### Exchange (Agent)

When the run has its resources and is about to start, the credential session
factory recognises the `oidc-exchange:` handle and:

1. Refuses a non-`LOCAL_POD` run.
2. For a token handle, verifies the token before reading anything it says:
   the RS256 signature under one of the issuer's public keys
   (`ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE`, the bundle the Master
   publishes), `iss`, `exp`/`nbf`/`iat`, that `project`, `job`, `run_id`,
   `attempt_id` and `agent` are the plan's and this Agent's, and that its
   `jti` was not delivered to another dispatch (a table in the Agent's
   journal, `agent_workload_tokens`, shared by its replicas; a row lives
   until the token's `exp`). The same dispatch again, a spot-preemption
   fallback, is the same run and is allowed. A token that fails any of these
   is refused, and nothing it claims is delivered or logged.
3. Decodes the handle; refuses one within 5 s of expiry
   (`ExpiredBeforeExchange`: the dispatch waited longer than the token's TTL).
4. For a spec handle, reads the token from the listed file.
5. Calls the provider, each endpoint checked against the allowlist:
   - **AWS**: `POST <sts_endpoint>/` form `Action=AssumeRoleWithWebIdentity`,
     `Version=2011-06-15`, `RoleArn`, `RoleSessionName` (run id, made safe:
     `[\w+=,.@-]`, 2–64), `WebIdentityToken`, `DurationSeconds`, `Policy`.
     XML response; `Credentials/AccessKeyId`, `SecretAccessKey`,
     `SessionToken`, `Expiration`; errors from `ErrorResponse/Error/Code`.
   - **GCP**: `POST <sts_endpoint>` form `grant_type=urn:ietf:params:oauth:grant-type:token-exchange`,
     `audience=<provider resource>`, `scope=cloud-platform`,
     `requested_token_type=…:access_token`, `subject_token_type=…:jwt`,
     `subject_token`; then `POST <iamcredentials>/v1/projects/-/serviceAccounts/<email>:generateAccessToken`
     with the federated token as Bearer and `{"scope": [...], "lifetime": "<n>s"}`.
   - **Azure**: `POST <authority>/<tenant>/oauth2/v2.0/token` form `client_id`,
     `scope`, `grant_type=client_credentials`,
     `client_assertion_type=urn:ietf:params:oauth:client-assertion-type:jwt-bearer`,
     `client_assertion`.
5. Checks the credentials: present, not expired, and (AWS, GCP) not outliving
   the requested duration by more than 2 min of skew.
6. Writes them for the run and returns the session; the run's environment
   gains:

   | Provider | Files and variables |
   |---|---|
   | all | `ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_FILE` (JSON: provider, principal, expiry, values), `ARTIO_ORCHESTRA_CLOUD_PROVIDER`, `ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_EXPIRES_AT` |
   | AWS | `AWS_SHARED_CREDENTIALS_FILE`, `AWS_CONFIG_FILE`, `AWS_PROFILE=artio-orchestra`, `AWS_REGION`/`AWS_DEFAULT_REGION` (if the profile sets a region); `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_SESSION_TOKEN`, `AWS_WEB_IDENTITY_TOKEN_FILE`, `AWS_ROLE_ARN`, `AWS_ROLE_SESSION_NAME` set **empty** so an SDK cannot prefer the Agent's own identity |
   | GCP | `CLOUDSDK_AUTH_ACCESS_TOKEN_FILE` and `ARTIO_ORCHESTRA_GCP_ACCESS_TOKEN_FILE` (the access token) |
   | Azure | `ARTIO_ORCHESTRA_AZURE_ACCESS_TOKEN_FILE` (the access token) |

   Google and Azure client libraries have no standard "access token file"
   setting; a job reads the file and builds a static-token credential.
7. When the run ends — success, failure, cancellation or preemption, the same
   path that revokes Vault leases — the directory is deleted. A spot-first
   run that falls back to its standard pool after preemption exchanges again
   with the same token; if the token has expired by then, the fallback fails
   with `ExpiredBeforeExchange` (raise `token_ttl_seconds` for spot-first
   jobs that need cloud credentials).

## Configuration

Nothing changes unless both sides opt in.

### Master

| Variable | Meaning |
|---|---|
| `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_FILE` | JSON profile file. Unset: `oidc-exchange:` is an unknown scheme, as before. A malformed file stops the process at startup. |
| `ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL` | The issuer (`iss`): `https://`, no trailing slash. Needed when any profile uses `token_source: orchestra`. |
| `ARTIO_ORCHESTRA_IDENTITY_ISSUER_KEY_FILE` | Unencrypted PEM RSA private key, ≥ 2048 bits (scheduler, outcome-consumer). |
| `ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE` | PEM bundle of public keys to publish (API). Set: the API serves `/.well-known/openid-configuration` and `/.well-known/jwks.json` without authentication. A private key in this file is refused. |

Profile file (`deploy/iam/identity-exchange.example.json` is a complete
example; `$comment` keys are allowed and ignored):

| Key | Providers | Default | Meaning |
|---|---|---|---|
| `provider` | all | required | `aws`, `gcp`, `azure` or `artio-vault` |
| `environments` | all | required, non-empty | target environments the profile may be used in |
| `projects` | all | any | projects that may use it (the delegation grant still applies) |
| `token_source` | all | `orchestra` | or `file:<absolute path on the Agent>` |
| `audience` | all (orchestra tokens) | per provider | the token's `aud`; for `artio-vault` a string or a list (default `["artio-custody", "artio-keyring"]`) |
| `purpose` | artio-vault | none | the `artio_purpose` claim: `^[a-z0-9][a-z0-9._-]{0,63}$`, the syntax the vaults accept |
| `token_ttl_seconds` | all | 300 | 60–3600; also bounds how long a dispatch may wait |
| `subject` | all | `job` | `job` → `sub=<project>/<job>`; `project` → `sub=<project>` (Entra allows 20 federated credentials per application) |
| `role_arn` | aws | required | |
| `duration_seconds` | aws | 3600 | 900–43200 (and ≤ the role's maximum) |
| `session_policy` | aws | none | IAM policy object, ≤ 2048 characters |
| `session_tags` | aws | `false` | send `project`/`job`/`run` session tags in the token (orchestra tokens only; the role's trust policy must allow `sts:TagSession`) |
| `region`, `sts_endpoint` | aws | global STS, or regional when `region` is set | |
| `workload_identity_provider` | gcp | required | `//iam.googleapis.com/projects/<number>/locations/global/workloadIdentityPools/<pool>/providers/<provider>` |
| `service_account` | gcp | required | email |
| `scopes` | gcp | `cloud-platform` | |
| `lifetime_seconds` | gcp | 3600 | 300–43200 |
| `sts_endpoint`, `iamcredentials_endpoint` | gcp | Google's | |
| `tenant_id`, `client_id`, `scope` | azure | required | `scope` must end in `/.default` |
| `authority_host` | azure | `https://login.microsoftonline.com` | sovereign clouds |

Unknown keys, keys of another provider, and malformed values are refused at
startup with the profile named.

### Agent

| Variable | Meaning |
|---|---|
| `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED` | `true` to redeem `oidc-exchange:` handles (and to deliver `artio-vault` tokens). Default `false`: a dispatch carrying one fails before the run starts, rather than running without the credentials it was dispatched with. |
| `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_DIRECTORY` | Where per-run credential directories are made (default: the system temp dir). |
| `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ALLOWED_ENDPOINTS` | Extra token-service origins (`https://host[:port]`; `http://` only to loopback). |
| `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_TOKEN_FILES` | Upstream token files profiles may name. |
| `ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL` | The Master's identity issuer URL, as the Master has it; a token's `iss` must equal it. Set with the next one, or neither. |
| `ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE` | The issuer's public key bundle (`public-keys.pem`, the one the Master's API publishes). Every Orchestra-signed token is verified against it before the Agent reads, delivers or logs any claim. Unset: the Agent warns at startup and refuses every run dispatched with such a token. |

The Agent's network policy, if egress is restricted, must allow HTTPS to the
token services.

### Helm

- Master: `master.identityExchange.{enabled, profiles, issuer.{url, serveDiscovery, secretName, signingKeyKey, publicKeysKey}}`.
  Profiles render into a ConfigMap. The Secret holds `signing-key.pem`
  (mounted 0400 into scheduler and outcome-consumer only) and
  `public-keys.pem` (mounted into the API when `serveDiscovery`). The schema
  requires at least one profile when enabled, `https://` without a trailing
  slash for the URL, and each provider's required keys.
- Agent: `agent.identityExchange.{enabled, allowedEndpoints, issuer.{url, secretName, publicKeysKey}, upstreamToken.{enabled, audience, expirationSeconds}}`.
  `issuer` names the Master's issuer URL and a Secret holding its public key
  bundle (only the public keys: copy `public-keys.pem` into the Agent's
  namespace), mounted read-only for token verification.
  Credentials go under the existing memory-backed `runtime-credentials`
  volume; `upstreamToken` projects the Agent's service-account token to
  `/var/run/secrets/artio-orchestra/upstream-token`.

Generating the key pair:

```sh
openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:3072 -out signing-key.pem
openssl pkey -in signing-key.pem -pubout -out public-keys.pem
kubectl create secret generic artio-orchestra-identity-issuer \
  --from-file=signing-key.pem --from-file=public-keys.pem
```

### Cloud-side controls

The issuer URL must serve the discovery document and JWKS over HTTPS where the
cloud can fetch them (AWS and Entra fetch them; GCP can also be given the JWKS
JSON directly). Then, per provider:

- **AWS**: an IAM OIDC identity provider for the issuer with audience
  `sts.amazonaws.com`; per role, a trust policy allowing
  `sts:AssumeRoleWithWebIdentity` (+ `sts:TagSession` with session tags) with `StringEquals`
  on `<issuer>:aud` and `<issuer>:sub`
  (`deploy/iam/aws-identity-exchange-trust-policy.example.json`). To cut off
  sessions already issued, attach a deny on `aws:TokenIssueTime`.
- **GCP**: a workload identity pool OIDC provider for the issuer (allowed
  audience defaults to `https://iam.googleapis.com/<provider>`), an attribute
  mapping `google.subject=assertion.sub` (optionally
  `attribute.project=assertion.project`), and
  `roles/iam.workloadIdentityUser` on the service account for
  `principal://iam.googleapis.com/projects/<n>/locations/global/workloadIdentityPools/<pool>/subject/<project>/<job>`.
- **Azure**: on the application (or user-assigned managed identity), a
  federated identity credential with issuer = the issuer URL, subject =
  `<project>/<job>` or `<project>`, audience `api://AzureADTokenExchange`.

Pin the subject. A trust policy that checks only issuer and audience admits
every job Orchestra signs for.

## Vault workload tokens (artio-vault)

Artio engines (Artio Ingest, Artio ETL) that re-identify values ask Artio
Custody or Artio Keyring, and prove who they are with a short-lived workload
token rather than a vault credential (artio-ingest ADR 0004, section 2). An
`artio-vault` profile makes Orchestra that token's issuer: the Master signs
one per run, and the Agent hands it to the run as a file. Nothing is
exchanged with a cloud, and no vault credential exists anywhere in
Orchestra.

### Profile

One profile per vault purpose, so the purpose a run may declare is pinned by
reviewed configuration, not by the job's own arguments:

```json
{
  "profiles": {
    "reveal-chargeback": {
      "provider": "artio-vault",
      "environments": ["prod-eks"],
      "projects": ["cards"],
      "audience": ["artio-custody", "artio-keyring"],
      "purpose": "chargeback",
      "token_ttl_seconds": 900
    }
  }
}
```

`environments` is required, `projects` optional, `audience` defaults to both
vaults (a string or a one-element list gives a scalar `aud`), `subject`
defaults to `job` (`sub=<project>/<job>`, the `principal` a vault grant
names), `token_ttl_seconds` is 60–3600 (default 300), and `purpose`, when
set, becomes `artio_purpose`. Cloud keys, `token_source: file:` and
`session_tags` are refused for this provider. The Master needs the issuer
(`ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL`, `ARTIO_ORCHESTRA_IDENTITY_ISSUER_KEY_FILE`).

### Selecting it

The job names the profile:

```json
{"launch_spec": {"runtime_identity_ref": "oidc-exchange:reveal-chargeback", "execution_mode": "LOCAL_POD", "...": "..."}}
```

and, as for every identity other than the environment's default, the
project needs a delegation grant for it on the environment:

```http
POST /projects/cards/environments/prod-eks/delegation-grants
{"identity_ref": "oidc-exchange:reveal-chargeback"}
```

Without the grant the dispatch is refused before anything is signed. Only
`LOCAL_POD` runs can be given the token.

### The token

Minted at dispatch, once per attempt: `run_id` is the dispatch's
`schedule_instance_id` and `attempt_id` its attempt, so a retry or a rerun
is a new dispatch and gets a new token with a new `jti`. A decoded payload:

```json
{
  "iss": "https://orchestra.example.com/oidc",
  "sub": "cards/reveal-disputes",
  "aud": ["artio-custody", "artio-keyring"],
  "iat": 1797152400, "nbf": 1797152400, "exp": 1797153300,
  "jti": "4f0d3c1e-1b0a-4c55-9f7e-0e2d3c4b5a69",
  "project": "cards", "job": "reveal-disputes",
  "run_id": "2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21",
  "attempt_id": "2f9c3b1e-7d8a-5c11-9a62-0d0c7e1f4b21-a0",
  "environment": "prod-eks", "agent": "cards-agent-a",
  "artio_purpose": "chargeback",
  "artio_exchange": {"v": 1, "provider": "artio-vault"}
}
```

`artio_exchange` carries only the provider name, which is how the Agent tells
a token to deliver from one to exchange; it names no cloud target and no
secret. The header is `{"alg": "RS256", "typ": "JWT", "kid": <JWK thumbprint>}`.

### Delivery

On an Agent with `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED=true`, the token
is written to `token`, mode 0600, in a fresh 0700 directory under
`ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_DIRECTORY`, and the run gets:

| Variable | Value |
|---|---|
| `ARTIO_REVEAL_TOKEN_FILE` | path of the token file; the engines re-read it for every vault request |
| `ARTIO_ORCHESTRA_WORKLOAD_TOKEN_EXPIRES_AT` | the token's `exp`, RFC 3339 UTC |

Before any of this, the token is verified (see "Exchange (Agent)" step 2):
a handle whose signature does not verify, that names another run, attempt,
job, project or Agent, or whose `jti` was already delivered to another
dispatch is refused, and the refusal is audited with a fingerprint of the
token, never its claims.

The directory is removed when the run ends. A token already within five
seconds of expiry when the run starts is refused (the run fails; raise
`token_ttl_seconds` if dispatches wait that long), and the Agent warns when a
job's timeout outlasts the token. The token is in no log, argument or
environment value: `ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF`, which runners
read, carries only `oidc-exchange` for an exchange handle, never the handle.
An Agent without the switch fails such runs before they start.

### A run longer than its token

A token is minted once, at dispatch, and lasts `token_ttl_seconds`, an hour at
most. A vault refuses it after that, so:

- a job that still asks a vault for values when its token has expired fails.
  Split the work into runs that reveal within the hour;
- a job that waits for a file, or in a queue, uses up its token while it
  waits. If it has expired by then, the run fails before the job starts.

Renewing it needs no change in the engines: they read the file again for every
request. It needs a way to ask the Master, which alone has the signing key. This
is the design, not built yet:

1. *Ask.* When half of the token's life is over, and when a run starts with an
   expired one, the Agent process that holds the run's execution lease asks, on
   the outcome topic, which it may already write: dispatch, attempt, and the
   public half of a key pair it made for this run.
2. *Decide.* The Master answers only while the run is `RUNNING` in its own
   records on that dispatch and attempt, and only for the Agent it was
   dispatched to. It goes through the same gates as at dispatch (delegation
   grant, profile, environment, project), with the identity the dispatch was
   made with, so a grant that was withdrawn ends the renewals. A limit per
   profile (`renew_for_seconds`, none by default) ends them too.
3. *Answer.* The new token, with a `jti` of its own, goes out on the control
   topic, encrypted to that key: with several replicas another one can read it
   from the topic first, and leaves it in the journal for the one that has the
   run. So no readable token is in the topic, the journal or a dead letter.
4. *Hand over.* The Agent verifies it as it does the first, and that the run is
   still its own and not over; then it writes a new file beside the old one and
   renames it over it. Nothing asks once the run has ended, was cancelled, or is
   another process's: the key pair is in memory only, and goes with the run.

It is a new message in both directions and a new record in the dispatch, so Master
and Agents have to be upgraded in that order, and an Agent asks only a Master that
says it can answer.

### How the vaults trust it

Each vault's reveal policy names the issuer and a JWKS file, and grants by
`sub`:

```json
{
  "issuers": [{"issuer": "https://orchestra.example.com/oidc", "jwks_file": "jwks.json"}],
  "grants": [{"id": "chargebacks-2026q4", "principal": "cards/reveal-disputes",
              "purposes": ["chargeback"], "...": "..."}]
}
```

The JWKS is written from the issuer's public keys, offline, so the issuer URL
need not be reachable from the vault (or at all):

```sh
python -m artio_orchestra_identity.oidc_issuer publish ./issuer \
  --issuer https://orchestra.example.com/oidc --public-keys public-keys.pem
# writes ./issuer/.well-known/openid-configuration and ./issuer/.well-known/jwks.json
```

Copy `jwks.json` to the vault's `jwks_file`. The Master API also serves it at
`/.well-known/jwks.json` when `ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE`
is set. The vault checks the signature (RS256 only), `iss`, its own audience
in `aud`, `exp` and `nbf`, and, when `artio_purpose` is present, that the
request's purpose equals it. During a key rotation, publish both public keys.

## Audit

All records go to the `artio-orchestra.identity.exchange` logger as structured
fields (JSON lines with `ARTIO_ORCHESTRA_JSON_LOGGING`). None contains a
token, a key or a credential.

| Where | Message | Fields |
|---|---|---|
| Master | `identity exchange token issued` / `… refused` | `outcome`, `profile`, `provider`, `principal` (role ARN / SA / client id; `artio-vault:<purpose>`), `subject`, `audience`, `purpose` (artio-vault), `jti`, `project_id`, `job_id`, `run_id`, `attempt_id`, `target_environment_id`, `agent_id`, `expires_at` or `reason` |
| Agent | `vault workload token delivered` / `… refused` (artio-vault) | `outcome`, `provider`, `purpose`, `jti`, `subject`, `project_id`, `job_id`, `run_id`, `attempt_id`, `target_environment_id`, `agent_id`, `message_id`, `expires_at` or `reason`. A token that did not verify is logged with `token_fingerprint` (a SHA-256 prefix) and the plan's own `message_id`, `run_id`, `attempt_id`, `project_id`, `job_id`: never a claim from the token |
| Agent | `identity exchange succeeded` / `… failed` | `outcome`, `provider`, `profile`, `principal`, `project_id`, `job_id`, `run_id`, `attempt_id`, `target_environment_id`, `agent_id`, `expires_at` (credentials) or `reason`, `code`, `denied`; `elapsed` |

The existing `identity lease issued` record (hashed handle, expiry) is still
written for every dispatch. Cloud-side, CloudTrail shows the session name (=
run id) and session tags; Google and Entra sign-in logs show the subject.

## Failure modes

| Failure | Where | Effect |
|---|---|---|
| Profile file malformed, issuer key unreadable, URL not https | Master startup | Process does not start; message names the profile / variable |
| `oidc-exchange:` on a REMOTE job | Master dispatch | Dispatch refused before anything is signed |
| Profile unknown, environment or project not in profile, grant missing | Master dispatch | Dispatch refused (`ValueError` / `PermissionError`), nothing published, audited as `refused` |
| Token expired before the run started (queue, resource wait) | Agent | Run fails with `ExpiredBeforeExchange`; raise `token_ttl_seconds` or reduce queueing |
| Endpoint not allowlisted, token file not allowlisted | Agent | Run fails before any network call |
| Token signature, issuer or key unknown; token minted for another run, attempt, job, project or Agent; `jti` already delivered to another dispatch; Agent has no issuer keys | Agent | Run fails before anything is written or exchanged; audited with the token's fingerprint |
| Cloud unreachable / timeout (10 s) | Agent | Run fails, `… is unreachable`; the consumer's retry policy applies |
| Wrong audience, untrusted issuer, bad signature, unknown `kid` | Cloud | `InvalidIdentityToken`, `invalid_grant`, `AADSTS700212/700027`; run fails, `denied=true` |
| Subject not trusted, impersonation not granted, missing `sts:TagSession` | Cloud | `AccessDenied`, `PERMISSION_DENIED`, `AADSTS700213`; run fails |
| `duration_seconds` above the role's maximum | AWS | `ValidationError`; run fails |
| Credentials outlive the request or are already expired | Agent | Run fails; nothing written |
| Run longer than its credentials | Cloud, mid-run | Cloud calls fail with expired credentials; the Agent warned at start |
| Agent has the exchange disabled | Agent | The run fails before it starts, naming `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED`; enable it on both sides |

## Security properties

- No long-lived cloud secret in Orchestra: the only secret is the issuer's
  signing key, and it never leaves the two dispatching containers.
- Per run: credentials are minted for one run, named after it (AWS session
  name, tags; token `run_id`), and deleted when it ends.
- Least privilege by configuration: profile → one cloud principal, gated by
  environment, project, delegation grant, and the cloud's subject check.
- Short-lived: tokens minutes, credentials ≤ the requested duration (checked).
- Never logged or persisted: credentials exist only in Agent memory and the
  run's 0600 files; the token is never logged (its `jti` is).
- Every exchange audited on both sides, success and failure.

## Testing

**Tested against fakes, not live clouds.** `tests/identity_fakes.py` models:

- AWS STS `AssumeRoleWithWebIdentity` — Query API parameters, the documented
  XML success body and `ErrorResponse` errors (`InvalidIdentityToken`,
  `ExpiredTokenException`, `AccessDenied`, `ValidationError`);
- Google STS `v1/token` (RFC 8693) and IAM Credentials `generateAccessToken` —
  JSON bodies, `invalid_grant` / `invalid_target`, `PERMISSION_DENIED`,
  nanosecond `expireTime`;
- Microsoft identity platform v2 token endpoint — client-credentials with a
  federated assertion, `AADSTS700024/700027/700212/700213` errors.

Each fake verifies the token as the provider does: fetches discovery and JWKS
from `iss`, checks the RS256 signature, `exp`/`nbf`, audience and subject.

- `tests/unit/test_identity_issuer_and_profiles.py` — issuer (round-trip
  through the Master's own JWKS verifier), key handling, profile validation,
  minting, scope enforcement, audit content.
- `tests/unit/test_cloud_exchange.py` — each provider's success path; wrong
  audience, expired token (Agent-side and cloud-side), denied role /
  impersonation / subject, forged and edited tokens, endpoint and token-file
  allowlists, redaction, delivery files and cleanup.
- `tests/unit/test_identity_issuer_api.py` — the API's discovery and JWKS
  endpoints.
- `tests/integration/test_identity_exchange_flow.py` — over real HTTP: a
  local fake OIDC host serving the API's documents and the fake clouds; all
  three exchanges, negative cases, key rotation; and Master `Dispatcher` →
  bus → Agent `WorkConsumer` → job, with the job reading its AWS credentials
  file.
- `tests/deployment/test_identity_exchange_chart.py` — chart wiring.

Not tested: real cloud token services, real trust-policy evaluation, SDKs
reading the delivered files, clock skew against a real cloud. A live check
belongs in `ci/livecheck_credentials.py` once accounts exist.
