# Artio Orchestra

One scheduler for work that runs on premises and in every cloud, with a
record of every run.

A central **Master** holds job definitions, schedules, calendars, dependencies
and resource pools, decides when each job is due, and dispatches it over Kafka
(or PostgreSQL) to an **Agent** where the work belongs: on premises, EKS, GKE
or AKS. Each Agent launches the job's runtime there (a local pod, Spark, SQL,
Python, Java or a managed cloud service) through one generic Airflow DAG, so a
job is data, not code, and adding one never means writing or deploying a DAG
file. Every run reports its outcome and parameters back to the Master, and
its lineage to the governance record, so a chain of jobs across environments
is provable end to end. Importers bring AutoSys, Control-M and Tidal
definitions across.

**Pilots, commercial licences and questions:** contact@xogtatech.com. Part of
the [Artio data platform](https://github.com/xogtatech/artio).

## Status

**v1.8.0** (2026-12-28), source-available under BSL 1.1. The Master, Agent,
contracts, Helm charts and importers are tested in CI against PostgreSQL 17
and 18 and a real Kafka broker.

In the platform demo's recorded runs it scheduled the jobs across a laptop,
AWS, Google Cloud and Azure
([artio-ingest/deploy/platform-demo](https://github.com/xogtatech/artio-ingest/tree/main/deploy/platform-demo)).
On one machine against PostgreSQL 17, a single scheduler dispatches 925–937
due jobs a second through its dispatch ledger, and four partitioned schedulers
reach 3,015 a second; those figures are the scheduler alone
([docs/scheduler-benchmark.md](docs/scheduler-benchmark.md)).

## Supported platforms

Orchestra itself runs on Kubernetes against PostgreSQL 17 or 18 (the Helm
charts under `deploy/`), Python 3.11 or later; Java jobs need JDK 17 or later
(its Java runner image ships 21). It is not installed on a Cloudera cluster
and makes no call into one: the jobs it dispatches are Artio Ingest and Artio
ETL runs, and what those read from and write to a cluster is stated, and
proved in CI, in their own READMEs.

The platform's on-premises floor is **Cloudera Base on premises 7.3.1 SP3**
(build 7.3.1.500 or later), tested up to **7.3.5.0**, the newest release:

| Component | 7.3.1 SP3 (7.3.1.500+) | 7.3.5.0 |
|---|---|---|
| Hadoop | 3.1.1 | 3.4.2 |
| Hive | 3.1.3000 | 3.1.3000 |
| Spark 3 | 3.5.4 | 3.5.8 |
| Impala | 4.4.0 | 4.5.0 |
| Iceberg | 1.5.2 | 1.10.1 |
| Parquet | 1.12.3 | 1.16.0 |
| ORC | 1.8.3 | 2.0.3 |
| Kafka | 3.4.1 | 3.9.2 |
| ZooKeeper | 3.8.1 | 3.8.5 |

A job that runs on the cluster runs on **JDK 17** and **Python 3.11** only,
as 7.3.1 SP3 does.

**Not supported: CDP 7.1.9 (every service pack) and 7.3.1 before SP3.** CDP
7.1.9 ships Impala 4.0, which refuses a Parquet file whose footer records
format version 2, and both ship Spark 3.4 or older. Upgrade the cluster to
**7.3.1 SP3 (7.3.1.500)** or later. Nothing Cloudera has deprecated is
supported either: not Spark 2, not RHEL 7.9, not PostgreSQL below 14.

Known limit, for a job that writes timestamps: Hive 3.1's plain-Parquet
reader cannot read them (HIVE-21215, fixed only in Hive 4, which no Cloudera
release ships), so read them in Hive through the Iceberg table; Spark and
Impala read them either way.

## What it does not do

- **Native cloud credential exchange is tested against fakes, not live
  clouds, and is opt-in.** `oidc-exchange:<profile>` mints short-lived AWS
  (STS `AssumeRoleWithWebIdentity`), GCP (Workload Identity Federation) or
  Azure (Entra workload identity federation) credentials per run from a token
  Orchestra signs ([docs/design/identity-exchange.md](docs/design/identity-exchange.md)).
  The credentials are not refreshed: a run longer than their lifetime (AWS
  ≤ 12 h, GCP 1 h by default, Entra about an hour) loses cloud access, and they
  are delivered to `LOCAL_POD` runs only. `irsa:`, `gke-wi:`, `azure-wi:` and
  `spiffe:` remain pass-through: exchanged by the platform the job runs on;
  see [Authentication and trust](#authentication-and-trust).
- **Managed runtime drivers are tested against fakes, not live services.**
  Databricks, EMR, Dataproc, Glue, Synapse and the rest have no live account in
  CI; validating them is the deployment's, and
  `ci/livecheck_credentials.py` does the same for the cloud identity
  providers against real IAM.
- **PostgreSQL only, by design.** The Master's state, dispatch ledger and
  scheduler leases rely on PostgreSQL transactions and row locks; the SQLite
  backends were removed and there is no MySQL backend
  ([ADR 0001](docs/adr/0001-kafka-and-postgresql-boundaries.md)).
- **No Terraform or other infrastructure-as-code is provided.** Clusters,
  networking, IAM, PostgreSQL and Kafka are the deployment's;
  `deploy/terraform/` contains a note saying so.
- **No login page or browser OIDC flow.** In `jwt`/`jwks` mode a proxy must
  inject the console's bearer token.
- **Kafka mode runs one replica per Agent**; PostgreSQL transport mode allows
  several against a shared execution journal.
- **Not run in CI:** the kind cluster install, the cloud secret stores behind
  the External Secrets contract (only the contract is validated), live managed
  runtimes, and the console end to end in a browser.

## Shape

- **master/** — on-prem trusted control plane: API and console backend, global
  scheduler, dispatcher, registry, outcome consumer.
- **agent/** — distributed agents: consume work, run the one generic DAG,
  launch typed runtimes via drivers, report outcomes.
- **schemas/** — Avro message contracts (standard envelope plus an opaque
  `extra_attributes` tail), with full-transitive compatibility checks.
- **libs/** — shared core, Kafka/PostgreSQL bus, identity broker, storage,
  calendar, secrets.
- **ui/** — the operator console, shipped inside the Master image.
- **runtime_images/** — the local runtime images (Python, SQL, Java, Spark).
- **deploy/** — Helm charts (master, agent, Kafka via Strimzi, PostgreSQL for
  smoke/dev), per-cloud overlays, External Secrets contract, IAM notes.
- **migration/** — AutoSys JIL, Control-M JSON and Tidal JSON/TES XML
  importers. Semantics without an exact Orchestra equivalent are rejected,
  never approximated. Tested against original fixtures that cover each
  format's constructs.

Key invariants:

- Master/Agent communication is Kafka by default, with an explicit opt-in
  PostgreSQL transport (`ARTIO_ORCHESTRA_TRANSPORT=postgres`) running the same
  MessageBus contract ([ADR 0002](docs/adr/0002-postgres-transport-fallback-and-shared-agent-journal.md)).
  PostgreSQL holds Master state and Airflow metadata but is never an implicit
  bus.
- PostgreSQL is the only store. The Master and the Agent refuse to start
  without a DSN (`ARTIO_ORCHESTRA_POSTGRES_DSN` for the Master,
  `ARTIO_ORCHESTRA_JOURNAL_DATABASE` or the bus database for the Agent; a DSN
  with a password is read from the `_FILE` form, see [Secrets](#secrets)).
- One generic, attribute-driven DAG. A new standard field means one DAG
  change; a new `extra_attributes` key means none.
- A runtime job is a runtime type (what) times a target environment (where).
  One Agent may serve many environments.

The full capability list is in [docs/capabilities.md](docs/capabilities.md);
the governance evidence handoff in
[docs/governance-handoff.md](docs/governance-handoff.md); everything else in
[docs/](docs/README.md).

## Secrets

Every secret Orchestra reads is read from a file: set `NAME_FILE` to the path of
an owner-only file (mode 0400 or 0600; group-readable only through the process's
own group, which is how Kubernetes mounts a secret under the pod's `fsGroup`)
holding the value. A secret given as the plain variable `NAME` is refused at
startup, with an error naming `NAME` and `NAME_FILE`, because anything that can
read a process's environment can read it.

| Secret | Read by |
| --- | --- |
| `ARTIO_ORCHESTRA_POSTGRES_DSN` | Master API, scheduler, outcome consumer, notification delivery, `artio-orchestra environment`, the scheduler benchmark |
| `ARTIO_ORCHESTRA_BUS_DATABASE` | Master, Agent and `artio-orchestra dead-letter` on the postgres transport |
| `ARTIO_ORCHESTRA_JOURNAL_DATABASE` | Agent |
| `ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD` | Master, Agent and `artio-orchestra dead-letter` on Kafka |
| `ARTIO_ORCHESTRA_OIDC_HMAC_SECRET` | Master API under `ARTIO_ORCHESTRA_AUTH_MODE=jwt` |
| `ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS` | notification delivery (Slack URLs and PagerDuty routing keys) |
| `ARTIO_ORCHESTRA_LIVECHECK_VAULT_TOKEN` | `ci/livecheck_credentials.py` |

Notification routes carry those credentials, so each route URL must be
`https://` (certificate and hostname verified, no `user:password@`, never a
link-local or cloud metadata address); plain `http` is accepted only to
`127.0.0.1` or `[::1]` with `ARTIO_ALLOW_LOOPBACK_HTTP=1`, for development.
Delivery checks the routes at startup and on every send, refuses redirects,
and, connecting directly, checks the address it connects to after DNS
resolution.

A site whose egress goes through a proxy sets `HTTPS_PROXY` (an `http://`
proxy URL, credentials allowed; a bare `host:port` is one) and, for
destinations reached directly, `NO_PROXY`. Every proxy-reading part of
Orchestra (own links, the Agent, the OIDC JWKS fetch, cloud token exchange,
the Java and Spark runners) reads them by the estate's one proxy rule,
artio-ingest's
[docs/PROXY.md](https://github.com/XogtaTech/artio-ingest/blob/main/docs/PROXY.md),
and passes its shared test vectors (`docs/proxy-conformance.json`, kept equal
to artio-ingest's by `ci/check.sh`): upper case first, both spellings set and
different refused, `HTTP_PROXY` for http destinations only, `NO_PROXY` ports
and CIDRs honoured, `.name` matching only the names under it. The proxy is the site's
infrastructure, so it is honoured: delivery opens a CONNECT tunnel and TLS
stays end to end, verified against the destination, never the proxy. Every
other rule still holds, and destination names are still resolved locally and
refused if they point at a link-local or metadata address. The address the
proxy actually connects to is the proxy's choice and cannot be checked by
Orchestra, so the delivery role logs a loud warning at startup naming the proxy
(`http://host:port`, credentials shown only as `REDACTED`), and each
notification records `via_proxy` and `proxy` (the same form) on its delivery attempt, visible in
`GET /projects/{project_id}/notifications`. A proxy variable that is not
usable (malformed, a scheme other than `http`, a malformed `NO_PROXY` entry)
stops startup with an error naming the variable. The Agent honours the same
variables, warns once at startup, and records the proxy on every run (`proxy`
in `GET /projects/{project_id}/runs`); the Java and Spark runners map them onto
the JVM's `https.proxyHost`/`https.proxyPort`, `http.proxyHost`/`http.proxyPort`
and `http.nonProxyHosts`, leaving out (and warning about) a `NO_PROXY` entry
the JVM cannot express rather than widening it. Loopback,
link-local/metadata and the in-cluster Kubernetes API are always reached
directly, so a service-account token never goes to a proxy.

A PostgreSQL DSN with no password in it (the password in a `passfile=` or
`PGPASSFILE` file, or certificate authentication) is configuration, not a secret,
and may still be set in the plain variable.

To accept the plain variables while moving to files, opt in for the process with
`--allow-env-secrets` (the Master workers, the Agent and the tools take it) or
`ARTIO_ALLOW_ENV_SECRETS=1` (the only form the Master API, run by uvicorn,
takes). Each variable is then accepted with one warning, and removed from the
process environment once read. `--require-secret-files`
and `ARTIO_REQUIRE_SECRET_FILES=1`, the opt-in to this behaviour before it was the
default, are still accepted, change nothing on their own, and win over the opt-in
when both are set. A value of either variable that is not a boolean is an error.

What this cannot reach: variables a library or a job reads by itself. libpq reads
`PGPASSWORD`, the cloud SDKs read their own credential variables, and a job reads
whatever its code reads. Keep those out of the environment by configuration (a
passfile, a role, workload identity) rather than by this switch. A job does not
inherit them from the Agent unless they are named in
`ARTIO_ORCHESTRA_JOB_ENV_ALLOWLIST` (below).

### What a LOCAL_POD job sees of the Agent

A `LOCAL_POD` job is a process the Agent starts on its own host, as its own
user, so file modes alone do not keep one run's credentials from another.

- **Environment.** A job gets its own environment (its definition, its run
  parameters, what its credential sessions set) on top of an allowlist of the
  Agent's host variables: `PATH`, `HOME`, `USER`, locale (`LANG`, `LC_*`),
  `TZ`, `TMPDIR`, the egress proxy variables, `SSL_CERT_FILE`/`SSL_CERT_DIR`/
  `REQUESTS_CA_BUNDLE`, `JAVA_HOME`, `SPARK_HOME`, `HADOOP_HOME`,
  `HADOOP_CONF_DIR`, `HIVE_CONF_DIR`, `YARN_CONF_DIR`, `PYSPARK_PYTHON`,
  `KRB5_CONFIG`. Nothing else of the Agent's: none of its `ARTIO_ORCHESTRA_*`
  settings, DSNs or `*_FILE` secret paths. `ARTIO_ORCHESTRA_JOB_ENV_ALLOWLIST`
  (chart `agent.jobEnvAllowlist`) adds names or `PREFIX*` patterns, for
  variables a job is meant to have from the Agent's environment (for example
  from `agent.extraEnvFrom`); the Agent's own settings cannot be added.
- **Per-run isolation, where the host allows it.** On Linux with bubblewrap
  (`bwrap`) and unprivileged user namespaces, each job runs in its own user,
  mount, PID and IPC namespaces. The Agent's private roots (the directory it
  makes each run's credential, workload-token and governance directories in,
  `ARTIO_ORCHESTRA_LOCAL_PRIVATE_DIRECTORY`, default
  `$TMPDIR/artio-orchestra-private-<uid>`; `ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_DIRECTORY`;
  the job log directory; any in `ARTIO_ORCHESTRA_LOCAL_PRIVATE_ROOTS`) appear
  empty but for the run's own entries, the files the Agent's secrets are read
  from (every `*_FILE`, `*_LOCATION`, `*_KEY` it was started with) read as
  empty, and `/proc` shows only the job's own processes. The job holds no
  capability (`--cap-drop ALL`), so it cannot unmount what hides those
  paths. The Agent probes for this once at startup, checking from inside the
  sandbox that every capability set is empty, and logs what it found.
  A nested user namespace cannot give the job that power back: bubblewrap
  refuses one (`--disable-userns`, 0.8 and later) wherever it can apply it.
  Where it cannot (a read-only `/proc/sys`, for one), the probe shows from
  inside the sandbox that a nested user namespace either cannot be made or
  cannot unmount or bind around the private roots and secret files (the
  kernel locks the sandbox's mounts), and the sandbox is used without it.
  The startup log names which of these is in force
  (`LOCAL_POD sandbox, nested user namespaces: ...`); if neither is shown,
  isolation is unavailable.
- **Run the Agent as a non-root user.** The images and the chart run it as
  uid 10001. An Agent running as root (euid 0) never reports isolation as
  available: its jobs still run in the capability-dropped sandbox, but they
  are root on the host's files and devices (raw disks included), so nothing
  separates one run from another. It warns loudly at startup and runs
  `LOCAL_POD` jobs one at a time, and
  `ARTIO_ORCHESTRA_LOCAL_ISOLATION=required` refuses to start as root.
- **No isolation: one at a time.** Where the probe fails (macOS, no `bwrap`, a
  container whose seccomp profile refuses user namespaces, as the default
  Docker and Kubernetes profiles do), the Agent logs a loud warning at startup
  and runs `LOCAL_POD` jobs one at a time, so no two runs' credentials exist
  at once; a dispatch waits, unlaunched, until the running job ends.
  `ARTIO_ORCHESTRA_LOCAL_ISOLATION=required` (chart `agent.localIsolation`)
  makes the Agent refuse to start instead.
- **The Agent's own process, in every mode.** On Linux the Agent marks
  itself non-dumpable (`prctl(PR_SET_DUMPABLE, 0)`) before it reads any
  setting, so the kernel refuses a process of the same user its
  `/proc/<pid>/environ`, `mem`, `maps` and `fd/*`, and ptrace: an unisolated
  job cannot read the environment the Agent was started with or the files it
  holds open. Once its settings are in memory the Agent also removes every
  `ARTIO_ORCHESTRA_*` and `ARTIO_*_FILE` variable from its own environment. A
  job starts in a new session with stdin from `/dev/null` and no descriptor
  of the Agent's beyond its stdout and stderr pipes, and its own
  `/proc/self` is its own. The Agent is not core-dumped and debuggers
  (`py-spy`, `gdb`) need `CAP_SYS_PTRACE` to attach to it. Its command line
  stays world-readable, as every process's is; it carries no secret.

In production run each job as its own Kubernetes pod (`REMOTE` execution):
a pod per run is the separation this section approximates on one host. The test suite's
`ARTIO_ORCHESTRA_TEST_POSTGRES_DSN` is read by the tests, not by Orchestra, and is
not covered either.

## Install

### Local development

Python 3.11 is the minimum `pyproject.toml` admits and CI tests it; the
Master and Agent images run Python 3.13 (distroless, Debian 13), which CI
also tests. `constraints.txt` is resolved for 3.11 and newer. Every package, direct and
transitive, is pinned in [`constraints.txt`](constraints.txt):

```bash
python3 -m venv .venv
.venv/bin/python -m pip install -c constraints.txt --upgrade pip
.venv/bin/python -m pip install -c constraints.txt -e '.[dev,kafka]'
sh ci/check.sh
```

`ci/check.sh` needs network access: it installs ruff from PyPI, runs
`npm ci` against the npm registry and adds the Apache Airflow chart
repository for `helm dependency build`. For an air-gapped run, point pip
and npm at internal mirrors and the chart repository at an internal copy.

The governance bundle is parsed by
`artio_orchestra_master.governance_bundle`, in this repository; there is no
external parser package. The `aws`, `gcp` and `azure` extras add the SDKs the managed
runtime drivers need.

Tests that store anything need PostgreSQL. Point
`ARTIO_ORCHESTRA_TEST_POSTGRES_DSN` at a database the tests may create schemas
in; each test gets an empty schema and drops it afterwards. Without the
variable those tests skip and say why. `ARTIO_ORCHESTRA_TEST_KAFKA_BOOTSTRAP`
does the same for the broker-backed tests.

`tests/integration/test_local_orchestration.py` runs the whole flow without
external infrastructure. `sh ci/smoke-kind.sh` validates the charts and, with
`ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1`, builds the images and installs them on a
disposable two-node kind cluster with Strimzi.

### Kubernetes

The charts in `deploy/helm/` install the Master, the Agent (pinned to the
official Airflow `1.22.0` chart with KubernetesExecutor) and, optionally, a
Strimzi Kafka cluster with per-project ACLs. Images and charts are published to
`ghcr.io/xogtatech` on a tag, signed with cosign, with SBOM and provenance.
Production Kafka clients require `SASL_SSL`, SCRAM credentials and a trusted
CA; broker credentials and private keys are never read from repository
configuration. The PostgreSQL chart is for smoke tests and development; a
production Master points at an external PostgreSQL server.
On the PostgreSQL transport the Agents need not share the Master's login: the
Master's role owns the bus database and creates every table in it, and an
Agent's role holds only the rows in
[deploy/postgres/bus-agent-grants.sql](deploy/postgres/bus-agent-grants.sql)
(claim work, keep its journal, report outcomes; no DDL, no other table).

```bash
helm lint deploy/helm/kafka -f deploy/helm/kafka/values.example.yaml
```

Then follow [docs/operator-quickstart.md](docs/operator-quickstart.md): define
a job, run it, find out what happened.

## Authentication and trust

Orchestra has no identity provider of its own. In full in
[docs/AUTHENTICATION.md](docs/AUTHENTICATION.md); in short:

- **`jwks`** (the chart's default): RS256 bearer tokens verified against the
  issuer's JWKS, with issuer and audience checked. Subject, projects and roles
  come from the token. This is the production mode.
- **`jwt`**: HS256 tokens with a shared secret.
- **`header`** (the default outside the chart): operator, project and roles
  are read from request headers **and not verified**, and only from peers in
  `ARTIO_ORCHESTRA_TRUSTED_PROXIES` (required; the Master does not start in
  this mode without it). Safe only behind a proxy that authenticates the
  caller and overwrites those headers; the administrator role additionally
  requires `ARTIO_ORCHESTRA_HEADER_TRUST=true`.
- Tokens in `jwt` and `jwks` mode must carry `exp`.
- **Workload identities.** Orchestra checks that a project may use an
  identity in an environment before anything is issued. `vault:` is resolved
  to a single-use wrapping token; `oidc-exchange:<profile>` (opt-in) is
  exchanged per run for short-lived AWS, GCP or Azure credentials from an
  OIDC token Orchestra signs, by the Agent, just before the run — no
  long-lived cloud secret in Orchestra, tested against fakes only
  ([design](docs/design/identity-exchange.md)); `irsa:`, `gke-wi:`,
  `azure-wi:` and `spiffe:` are pass-through, exchanged by the platform the
  job runs on.

Every mutation, accepted or refused, is recorded in the operator audit table
and readable per project. Each project's records are hash-chained and
`artio-orchestra audit-log verify` checks them (what that does and does not
detect is in [docs/retention.md](docs/retention.md#operator-audit-log)); each identity lease issued at dispatch is logged
with a hashed handle. Who may change what is in
[docs/AUTHORIZATION.md](docs/AUTHORIZATION.md).

## What CI runs

On every pull request, and once a week on `main` (`.github/workflows/ci.yml`):
`ci/check.sh` — schema compatibility, the External Secrets contract, ruff,
pytest, the UI's tests and build, and the Helm charts' lint — three times: on
Python 3.11 against a PostgreSQL 17 service and against PostgreSQL 18, and on
Python 3.13 against PostgreSQL 17, each with a single-node Apache Kafka 3.8
(KRaft) service. It also builds the Master, Agent and runner images and runs
a job in each runner. A change to Markdown alone skips all of this, and so does a
merge whose pull request was green on the very same files (`ci/proved.sh`). A draft
builds the Master and Agent images only, and runs the rest once it is marked ready.
`ARTIO_ORCHESTRA_TEST_POSTGRES_DSN` and `ARTIO_ORCHESTRA_TEST_KAFKA_BOOTSTRAP`
are set, so the PostgreSQL-backed and broker-backed suites run rather than skip. Python packages are installed
from `constraints.txt`; actions are pinned to commit SHAs.

## Security

Report vulnerabilities to security@xogtatech.com; see [SECURITY.md](SECURITY.md).

## Platform releases

This repository keeps its own semver releases. Artio is also released as one
platform, tagged on [artio](https://github.com/xogtatech/artio): `v1.0.0`
for GA, `v1.0.0.100` for its first service pack, `v1.0.0.101` for that
service pack's first cumulative hotfix. Every artifact of one platform drop
carries `<this repository's version>.<platform>.<service pack>-<build>`, the
way Cloudera Runtime's hadoop-common `3.1.1.7.3.1.700-158` does: v1.5.0 in Artio 1.0.0 GA, build 1, is `1.5.0.1.0.0.0-1`.
The images this repository's release builds are promoted, not rebuilt: the
platform release tags `artio-orchestra-master:1.5.0` and
`artio-orchestra-agent:1.5.0` again as `1.5.0.1.0.0.0-1`, with OCI
annotations naming the platform. The charts keep their semver chart version;
the estate archive's master chart has `appVersion: "1.5.0.1.0.0.0-1"`, the
image it runs. The Python packages keep plain semver.
The build number and every part's release are in the umbrella's
`platform.json`; `scripts/platform.py` there prints each full version.

## Licensing

Artio Orchestra is source-available under the **Business Source License 1.1**
([LICENSE](LICENSE)), converting to Apache-2.0 four years after each version's
first public release. Production use is free for an organization that, with its
affiliates, has fewer than 50 employees and less than US$50 million in annual
revenue; any other production deployment needs a commercial licence from Xogta
Technologies Limited. Development, testing and evaluation are free for
everyone. Third-party dependencies retain their respective licenses; those
shipped in the container images are listed in
[THIRD_PARTY_NOTICES.md](THIRD_PARTY_NOTICES.md), and [NOTICE](NOTICE) holds
the attribution notice.
