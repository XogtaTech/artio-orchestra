# Security Policy

## Supported versions

| Version | Status |
|---|---|
| `main` | Security fixes land here first |
| Tagged releases | The latest release (see `CHANGELOG.md`) |

## Reporting a vulnerability

**Email: security@xogtatech.com**

Please do not open a public issue for anything exploitable. Include the
component (Master API, scheduler, Agent, identity broker, a Helm chart, an
importer), the auth mode and transport in use, and a reproduction if you have
one. We aim to acknowledge within 3 business days and to publish a fix or
mitigation within 90 days, sooner for something being exploited. Coordinated
disclosure is expected in return, and reporters are credited unless they ask
not to be.

There is no bug bounty.

## What is in scope

Orchestra decides what runs where, and with which identity. In scope:

- **Authentication bypass in `jwt` or `jwks` mode**: a token accepted that
  should not be (signature, algorithm, issuer, audience, `exp`/`nbf`), or a
  JWKS key used that the issuer did not publish.
- **Authorization bypass**: a principal reading or changing another project's
  jobs, runs, audit records or evidence, or changing a setting
  (environments, delegation grants, resource pools, calendars) without the
  administrator role. See `docs/AUTHORIZATION.md`.
- **Identity escalation**: a job dispatched with an identity its project was
  not granted in that environment, or a lease that outlives its bound; an
  Agent delivering an Orchestra-signed token that does not verify, that was
  minted for another run, attempt or Agent, or whose `jti` it already
  delivered to another dispatch.
- **Secret disclosure**: a Vault path, wrapping token, Kafka credential,
  signing key or job secret reaching a log, an audit record, an API response
  or a Kafka message it should not.
- **LOCAL_POD job separation**: a job reading another run's credentials,
  workload token or governance hand-off, or the Agent's own settings or
  secret files, on an Agent that reports isolation available; or two
  LOCAL_POD jobs running at once on one that reports it unavailable. See
  README.md, "What a LOCAL_POD job sees of the Agent". On a host without
  isolation, jobs run one at a time as the Agent's user and can read
  whatever that user can outside the private roots, except the Agent's own
  process: a job reading the Agent's `/proc/<pid>/environ`, `mem` or `fd/*`
  on Linux is in scope in every mode. An Agent running as root never reports
  isolation available and its jobs are root on the host; run it as a
  non-root user (the images and the chart use uid 10001). A job of a root
  Agent unmounting its sandbox's private roots or secret files is in scope,
  and so is any job doing so from a nested user namespace.
  Run each job as a Kubernetes pod in production.
- **Governance evidence forgery**: an outcome's evidence accepted without a
  valid Ed25519 signature from the key bound to its source.
- **Importer input**: an AutoSys, Control-M or Tidal file that causes code
  execution, unbounded resource use, or a silently different schedule.
- **The Helm charts**: a default that exposes a service, runs privileged, or
  weakens TLS or authentication.

Stated windows, not defects (report a key or token trusted beyond them):

- **OIDC key revocation in `jwks` mode.** A key the identity provider
  removes is trusted for at most `ARTIO_ORCHESTRA_OIDC_JWKS_CACHE_SECONDS`
  (300 s) while JWKS refreshes work and `ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS`
  (3600 s by default, at most 7 days) while they fail; a token's own `exp`
  (at most 24 hours ahead) bounds it after that. `/metrics` reports the key
  set's age as `artio_orchestra_oidc_jwks_age_seconds`.

Out of scope, because they are documented trust decisions rather than defects
(`docs/AUTHENTICATION.md`):

- Forged headers in `header` auth mode. That mode believes its headers; it is
  for use behind an authenticating proxy.
- What a cloud identity can do once the platform exchanges it. `irsa:`,
  `gke-wi:`, `azure-wi:` and `spiffe:` references are passed through.
- A principal with write access to a project's Kafka work topic dispatching
  work to that project's Agent.
- A Spark job's code reading the egress proxy credential the run hands it.
  The credential reaches the driver and executors as `HTTPS_PROXY` (and
  `HTTP_PROXY`, when that one carries credentials) from the
  run's Secret, so the job can read it; it is the job's own credential, kept
  out of Spark configuration, the submit pod's spec, logs and evidence
  (`runtime_images/spark_runner/README.md`). Issue one proxy account per job.

Also out of scope: vulnerabilities in Airflow, Kafka, PostgreSQL, FastAPI or
other dependencies themselves. Report those upstream and we will take the
fixed version; `constraints.txt` pins what we ship.
