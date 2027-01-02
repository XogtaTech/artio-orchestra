# What is implemented

What the code implements today, in more detail than the README. What CI
runs, and what it does not, is in the README; the limits are in the README's
"Limits" section and in `docs/architecture.md`'s gap register.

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
	The signed bytes, signature and public key are kept, and `artio-orchestra
	signed-bundle` exports them and verifies them offline.
- A hash-chained operator audit log, with purge checkpoints, heads anchored in
	the write-once evidence archive, and `artio-orchestra audit-log verify`.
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
	marker `<name>.used` after its run succeeds; a failed run leaves it alone.
	Of several markers that are there together each dispatch takes one, the
	oldest first.
	An arrival releases one run, across restarts and in every replica: the
	journal keeps each file's path, size and modification time. A marker is read only as
	a regular file directly in the watch directory, never through a symlink
	(the watch directory itself may be reached through one), and at most 1 MiB;
	one whose keys collide (the same key twice, or `run-mode` and `run_mode`,
	which both become `ARTIO_ORCHESTRA_PARAM_RUN_MODE`) is refused too. A refused
	marker does not release the run: the dispatch is reported SKIPPED with the
	reason. A dispatch waiting on a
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
	and terminal acknowledgement. The clients for Lambda, Glue and EMR are constructed
	from chart values (`ARTIO_ORCHESTRA_MANAGED_RUNTIMES`, with the `artio-orchestra[aws]` extra
	in the image); the others are built by a deployment's own code. They
	retry transient provider faults with capped exponential backoff (client
	errors fail fast; a job is submitted again only to a service that recognises it, or
	after it was looked for), paginate reconciliation scans, and persist synchronous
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
