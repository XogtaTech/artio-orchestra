# Artio Orchestra

Controlled multi-Airflow central orchestration engine — orchestration without a DAG per job.

## Licensing

Artio Orchestra is source-available under the **Business Source License 1.1**
([LICENSE](LICENSE)), converting to Apache-2.0 four years after each version's first public release. Production use
is free for an organization that, with its affiliates, has fewer than 50
employees and less than US$50 million in annual revenue; any other production
deployment needs a commercial licence from Xogta Technologies Limited.
Development, testing and evaluation are free for everyone. Third-party
dependencies retain their respective licenses.

## Shape
- **master/** — on-prem trusted control plane: authoring UI backend, global scheduler, dispatcher, registry, outcome consumer.
- **agent/** — distributed Child / scheduler agents: consume work over Kafka, run the ONE generic DAG, launch typed runtimes via drivers, report outcomes.
- **schemas/** — source-of-truth ③/④ message contracts (standard envelope + extra_attributes tail).
- **libs/** — shared core, kafka, identity (② chain), storage, calendar, secrets.
- **ui/** — ⑤ scheduling UI (Tidal/Control-M/Autosys-like).
- **runtime_images/** — Artio Orchestra-provided local runtime images.
- **deploy/** — Helm charts + per-cloud overlays (onprem/aks/gke/eks) + Kafka + external-secrets. `deploy/terraform/` holds only a README describing the cloud IaC still to be written; there is no Terraform code yet.
- **migration/** — Autosys / Control-M / Tidal importers. AutoSys: real-dump
	tolerant (comment banners, insert_machine blocks, split job_type lines,
	box containers as no-op markers with STARTED edges to children, word
	operators, minute-threshold alarms). Control-M: Command/Script/
	EmbeddedScript jobs (both field spellings), Defaults.Job scoping,
	SubFolder nesting, Type:Flow sequences as SUCCESS edges, Automation-API If
	blocks (Mail → NOTIFY, corrective Run → FORCE_DOWNSTREAM), MonthDays +
	WeekDays compiled into exact cron. Tidal JSON plus the documented TES servlet XML (the format Tidal's own
	REST API and Transporter speak — job elements, repeat-interval crons,
	duration timeouts, concurrency; dependencies/calendars live in separate
	Tidal objects). Semantics without exact
	Artio Orchestra equivalents are rejected explicitly, never approximated silently.
	Validated against public corpora: an 82-job real-world JIL and BMC's
	official automation-api-quickstart samples.

## Key invariants
- Master/Child communication = Kafka by default (real-time bus), with an
  explicit opt-in PostgreSQL transport (`ARTIO_ORCHESTRA_TRANSPORT=postgres`) running the
  identical MessageBus contract for mature workspaces without Kafka
  ([ADR 0002](docs/adr/0002-postgres-transport-fallback-and-shared-agent-journal.md)).
  PostgreSQL may persist Master control-plane state and Airflow metadata, but is
  never an implicit comms bus.
- One generic, attribute-driven DAG. New standard field = update it once; new extra_attributes key = zero DAG change.
- Runtime job = runtime_type (what) x Target Environment (where: k8s_cluster | dedicated cloud project). Agent->environment is 1:N.
- Master safely on-prem; children/agents distributed across on-prem/AKS/GKE/EKS.

See docs/ and the "Artio Orchestra" project design docs for the full rationale.
The [implemented architecture and gap register](docs/architecture.md) shows the
current runtime topology and production-readiness gaps.

## Implemented foundation

The first executable vertical slice is available:

- Versioned Avro contracts for `work.dispatch`, `outcome.progress`, and
	`outcome.final`, with full-transitive registry policy.
- Python domain models and Avro codecs that preserve `extra_attributes` as
	opaque bytes.
- Kafka-shaped transport boundary with deterministic tenant/project topics and
	an in-memory at-least-once adapter for local tests, plus a production
	`confluent-kafka` adapter with idempotent publishing and manual commits.
- Target Environment registry, scoped identity resolution, Master dispatcher,
	Agent work consumer, local runtime driver, outcome reporter, and Master
	outcome consumer.
- PostgreSQL-backed environment/job registry with optimistic versions, persistent
	agent bindings and delegation grants, environment/dependency references, and
	dependency-cycle rejection, validated against PostgreSQL 17. The Master and
	the Agent keep all of their state in PostgreSQL and refuse to start without
	a DSN (`ARTIO_ORCHESTRA_POSTGRES_DSN` for the Master,
	`ARTIO_ORCHESTRA_JOURNAL_DATABASE` or the postgres bus database for the Agent).
- An identity broker that routes `irsa:`, `gke-wi:`, `azure-wi:`, `spiffe:` and
	`vault:` references to a provider and issues a short-lived lease scoped to
	the environment, project and agent. Only Vault has a concrete provider
	(opt-in, given an `hvac`-compatible client; it dispatches a response-wrapped
	handle). The cloud schemes and SPIFFE are reference providers: they validate
	the reference and pass it through, and the platform (an EKS service account,
	GKE/Azure workload identity) exchanges it for credentials; Orchestra makes no
	STS `AssumeRoleWithWebIdentity` or other cloud SDK call. A native client can be
	injected per scheme (`workload_identity_broker(native_clients=...)`); none is
	shipped. See `libs/artio_orchestra_identity`. Job-level identity overrides
	require an explicit environment grant.
- Progress/final correlation and downstream signal collection.
- Project-scoped governance storage and APIs for OpenLineage run events (the
	run-event shape, with any `schemaURL`; no spec version is pinned, and the tests
	use the 2-0-2 schema URL),
	with idempotent append, run/job queries, arbitrary facet preservation, and
	shared PostgreSQL persistence.
- Opt-in governance handoff for ETL, parq, and Artio producers. Local executions
	materialize a private canonical context, collect schema `1.1.0` evidence, and
	place bundles up to 512 KiB in the final outcome. Larger or managed-runtime
	bundles use credential-free durable URIs through injected publisher/resolver
	adapters. Evidence is signed over canonical JSON with Ed25519 and verified
	against the trusted key bound to the outcome source. Master enforces the
	outcome correlation root and imports artifacts, dataset versions, evidence
	events, and OpenLineage events idempotently before acknowledging the outcome.
	Malformed governance evidence is quarantined without blocking later outcomes.
- A single generic DAG interpreter that maps every standard dispatch field into
	an immutable execution plan, selects drivers by `runtime_type`, and forwards
	opaque job attributes byte-for-byte.
- Shared named business calendars with holiday/override rules and positive or
	negative nth-business-day resolution for Master-side time triggers.
- Master-side evaluation for calendar/cron time triggers, cross-project and
	named-signal dependencies, events, global resources/concurrency, and start/SLA
	guards, with local file-watch details forwarded to agents.
- Agent-side arrival/modify/delete file watches with size, stability, and timeout
	rules, plus local resource leases that block execution without acknowledging
	the Kafka work record. A watch may name a **JSON control file (marker)**:
	its arrival releases the run, its fields become `ARTIO_ORCHESTRA_PARAM_<NAME>` (a
	`business_date`/`effective_date` becomes the run's effective date), its path
	travels as `ARTIO_ORCHESTRA_MARKER_FILE` for the job to reconcile what it promises
	(records, bytes, sha256/md5/sha1/crc32), and the Agent renames a released
	marker `<name>.used` after its run succeeds — so a restarted Agent does not
	release it again, and a failed run leaves it alone. A dispatch waiting on a
	local condition is re-checked every cycle, not once per bus lease.
- The scheduler runs **dependency-only jobs once per completion of what they
	wait for** (their slot is the moment their dependencies last finished, not
	the clock), requires every dependency to have completed *since the job's own
	last run*, requires dependencies that disagree on identity parameters to
	settle first, and **settles a slot that came due while the job was disabled
	as skipped** — enabling a job is not a request to catch up. In-flight
	dispatches hold the slot; a watcher is silent, so it never becomes a job's
	latest outcome and stalls its dependents.
- Run parameters flow through the graph: a dependent run **inherits the
	parameters of the runs it waited for**, marked as such and ranked lowest —
	the control file, then the run's own request, outrank them.
- The Postgres bus commits offsets as a contiguous prefix; an acknowledged
	record behind a straggler is remembered, not redelivered.
- Resumable managed-service execution within a live Agent process across
	Databricks, Lambda, Dataflow, Cloud Functions, EMR, Dataproc, Glue, Azure
	Synapse, and Azure Functions, with stable run correlation, driver cancellation,
	and terminal acknowledgement. Managed clients are constructed from chart
	values (`ARTIO_ORCHESTRA_MANAGED_RUNTIMES`, optional `artio-orchestra[aws|gcp|azure]` SDK extras),
	retry transient provider faults with capped exponential backoff (client
	errors fail fast), paginate reconciliation scans, and persist synchronous
	invocation results durably so agent restarts still deliver terminal
	outcomes. Live provider-API validation remains deployment-owned.
- Local executions stream stdout/stderr to per-run log files while running,
	cap in-memory capture at 1 MiB per stream, kill whole process groups on
	timeout, and refuse container runtimes without an explicit command.
- The scheduler jumps cron triggers directly between matching minutes,
	evaluates jobs in priority order, escalates `must_complete_by` breaches of
	active work through the notification outbox exactly once per deadline, and
	is load-tested at 10,000 schedules with concurrent-leader contention drills.
- Agent Helm deployment pinned to the official Airflow `1.22.0` chart with
	KubernetesExecutor, triggerer, external metadata Postgres, one mounted generic
	DAG, and a hardened Kafka consumer pod.
- Provider-neutral Airflow task specifications mapping local plans to
	KubernetesPodOperator settings and managed-service plans to deferrable provider
	operators without importing Airflow into shared orchestration libraries.
	- Executable Agent process bootstrap with validated environment configuration,
	  secure Kafka/TLS wiring, continuous polling, and graceful SIGTERM/SIGINT
	  shutdown for Kubernetes operation.
- Helm charts for the master and agent: a worker probe timeout value
	(`health.probeTimeoutSeconds`, 5 s default), agent deployments replaced
	(`Recreate`) rather than rolled — one agent per state volume — and a
	`master.updateStrategy` override, because a rolling master needs cluster
	headroom a small one does not have. The EKS agent reports its heartbeat
	under its own child-Airflow reference, so two agents no longer share one
	heartbeat row.

## Local development

Requires Python 3.9 or newer.

From the source-only delivery root, use the bootstrap so the bundled governance
bindings are installed before Artio Orchestra's exact `1.1.0` dependency is resolved:

```bash
./bootstrap-python.sh artio-orchestra
artio-orchestra/.venv/bin/python -m pytest artio-orchestra/tests
```

For a manual install, install the bundled package first:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install --upgrade pip setuptools
.venv/bin/python -m pip install -e ../xogtatech-platform-shared/governance-contract/generated/python
.venv/bin/python -m pip install -e '.[dev]'
.venv/bin/pytest
```

Tests that store anything need PostgreSQL, Orchestra's only database. Point
`ARTIO_ORCHESTRA_TEST_POSTGRES_DSN` at a database the tests may create schemas
in (CI runs a `postgres:17` service for this); each test gets an empty schema
and drops it afterwards. Without the variable those tests skip and say why.

Install the optional native Kafka client when connecting to a broker:

```bash
.venv/bin/python -m pip install -e '.[kafka]'
```

Production clients require `SASL_SSL`, SCRAM credentials, a trusted CA, and
mounted client certificate/key paths. Broker credentials and private keys are
never read from repository configuration.

The Strimzi chart in `deploy/helm/kafka` provisions an on-prem KRaft cluster,
durable topics, and literal per-project ACLs. Render the included example with:

```bash
helm lint deploy/helm/kafka -f deploy/helm/kafka/values.example.yaml
helm template artio-orchestra-kafka deploy/helm/kafka \
	--namespace artio-orchestra-kafka \
	-f deploy/helm/kafka/values.example.yaml
```

The integration test in `tests/integration/test_local_orchestration.py` runs the
whole implemented flow without external infrastructure. For Kubernetes chart
and API validation, run `sh ci/smoke-kind.sh`; it always runs that flow and can
create a disposable two-node kind cluster when `ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1`.
Orchestra's stores are tested against a real PostgreSQL service in CI, as is
the optional PostgreSQL transport bus (`ARTIO_ORCHESTRA_TEST_POSTGRES_DSN` gates those suites). In postgres
transport mode agents may run multiple replicas against the shared execution
journal ([ADR 0002](docs/adr/0002-postgres-transport-fallback-and-shared-agent-journal.md));
Kafka mode remains single-replica per agent. The kind preflight builds the
Master and Agent images locally, loads them onto both nodes, installs the
Strimzi operator, and waits for the Kafka cluster; the remaining installed
define-to-outcome assertion is tracked as G9 in `docs/architecture.md`.

## What CI runs

On every pull request and every push to `main` (`.github/workflows/ci.yml`):
`ci/check.sh` — schema compatibility, the External Secrets contract, ruff,
pytest, the UI's tests and build, and the Helm charts' lint — twice, once
against a PostgreSQL 17 service and once against PostgreSQL 18, each with a
single-node Apache Kafka 3.8 (KRaft) service. `ARTIO_ORCHESTRA_TEST_POSTGRES_DSN`
and `ARTIO_ORCHESTRA_TEST_KAFKA_BOOTSTRAP` are set, so the PostgreSQL-backed
and broker-backed suites run rather than skip.

Not run in CI: `ci/smoke-kind.sh` with `ARTIO_ORCHESTRA_RUN_KIND_SMOKE=1`
(a two-node kind cluster with Strimzi; too heavy for a hosted runner), the
cloud secret stores behind the External Secrets contract (only the contract
is validated), and the operator console end to end in a browser.

## Manual governance handoff

Governance is disabled unless dispatch `extra_attributes` is a JSON object with
a `artio_orchestra_governance` object. The required fields are `dataset_id`,
`identity_audit_handle`, `component_version`, and `definition_version`.
`retention_class`, `classification`, `causation_id`, and `trace_id` are
optional. Remote executions additionally require credential-free absolute
`context_uri` and `evidence_uri` values.

Local jobs receive `--artio-orchestra-context <path> --evidence-out <path>` by default;
the option names may be overridden with `context_argument` and
`evidence_argument`. Managed clients pass a versioned URI descriptor through
their native payload or argument surface. Runtime wrappers are responsible for
writing context and a signed `{bundle, attestation}` envelope at the declared
evidence URI. The canonical evidence `correlation_id` is the dispatch message
ID, which is also the final outcome envelope correlation ID.

Applications using URI transport must inject an adapter with
`publish_json(path, uri)` into `AgentApplication` and an adapter with
`read_json(uri)` into `OutcomeConsumerApplication`. These adapters own cloud
SDK selection and workload credentials; credentials must not be embedded in
the governance URIs or dispatch metadata.

Governed evidence fails closed unless signing is configured. The Agent reads an
Ed25519 private PEM from `ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY`; its
`ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY_ID` defaults to `ARTIO_ORCHESTRA_AGENT_ID`. The Master reads
`ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS` as a JSON object mapping key IDs to mounted
public PEM paths. By default an outcome source must equal its attestation key
ID; rotations can use `ARTIO_ORCHESTRA_GOVERNANCE_SOURCE_KEYS`, a JSON object mapping
source IDs to trusted key IDs. Private key bytes never enter Kafka metadata.

Inline and URI bundles are verified before any governance write. Invalid
schema, fields, tenant/project/run linkage, correlation, signature, or missing
URI configuration raises a governance rejection and is sent to dead letters.
Resolver and database operational failures retain the normal durable retry
path. Local context, evidence, and spool directory are deleted after collection
or failed reporting so governed executions do not accumulate temporary files.

## Operator console

The scheduling UI builds to static assets (`ui/dist`) and ships inside the
Master image; set `master.api.console.enabled=true` (default) to serve it from
the API process. Runtime configuration — API base, bus label, auth mode —
comes from `/ui-config.js` at load time, so one image serves Kafka and
PostgreSQL transports without rebuilding.
