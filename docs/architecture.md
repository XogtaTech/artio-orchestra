# Artio Orchestra architecture and gap register

Status snapshot: 2027-01-02. The master specification remains the product brief;
this page describes the repository as implemented. Update it whenever a component
crosses an implementation boundary.

## Status legend

- **Implemented**: executable code exists and is covered by repository tests.
- **Partial**: useful code exists, but production wiring or a required boundary is incomplete.
- **Gap**: no production implementation exists, or the deployed path is broken.
- **External**: infrastructure or workload owned outside Artio Orchestra.

## Deployment and data flow

```mermaid
%%{init: {"flowchart": {"defaultRenderer": "elk", "nodeSpacing": 30, "rankSpacing": 55}}}%%
flowchart LR
    classDef implemented fill:#e8f5e9,stroke:#237a3b,color:#102a18,stroke-width:1.5px
    classDef partial fill:#fff4d6,stroke:#a66a00,color:#3d2900,stroke-width:1.5px
    classDef gap fill:#fde8e7,stroke:#b42318,color:#4a1712,stroke-width:2px
    classDef external fill:#edf1f5,stroke:#596773,color:#1f2933,stroke-width:1.5px

    subgraph OPERATOR["Operator boundary"]
        direction TB
        UI["React console<br/>authoring, runs, health"]:::implemented
        CLI["Artio Orchestra CLI<br/>schema and environment operations"]:::implemented
        IDP["Enterprise identity provider<br/>OIDC JWKS"]:::external
    end

    subgraph MASTER["Trusted on-prem Master control plane"]
        direction TB
        API["FastAPI control API<br/>verified project-scoped CRUD"]:::implemented
        SCHED["Scheduler daemon<br/>T1, T3, T4, global T5"]:::implemented
        DISPATCH["Dispatcher<br/>identity resolution and work dispatch"]:::implemented
        CONSUMERS["Outcome and heartbeat consumers<br/>post-run actions"]:::implemented
        AUX["Notification worker and Master Airflow"]:::implemented
        PGREG["PostgreSQL Master storage<br/>all process-owned stores"]:::implemented
        AUTH["OIDC JWKS principal<br/>project and role authorization"]:::implemented
    end

    subgraph BUS["Hardened Kafka boundary"]
        direction TB
        WORK["Strimzi work.dispatch<br/>per-project topic and ACL"]:::implemented
        OUTCOME["Strimzi outcomes<br/>per-tenant topic and ACL"]:::implemented
        HEARTBEAT["Child heartbeat topic and ACLs<br/>tenant-scoped Strimzi resources"]:::implemented
    end

    subgraph CHILD["Project Child execution plane: EKS, GKE, AKS, or on-prem"]
        direction TB
        AGENT["Agent consumer and heartbeat reporter<br/>durable execution journal"]:::implemented
        GENERIC["Single artio_orchestra_generic DAG<br/>KubernetesExecutor and triggerer"]:::implemented
        DRIVERS["Local drivers, and managed-service drivers<br/>tested against fakes only"]:::partial
        LOCAL["T2 file watch and local T5 resources"]:::implemented
        CHILD_META["Child Airflow metadata PostgreSQL<br/>external TLS database"]:::external
    end

    subgraph TARGETS["Runtime target boundary"]
        direction TB
        PODS["Local runtime pods<br/>Python, Java, Spark, SQL"]:::implemented
        CLOUD["Managed runtimes<br/>the chart enables Lambda, Glue, and EMR"]:::partial
        CLOUD_ID["Per-run credentials by identity exchange<br/>IRSA, GKE WI, Azure WI, SPIFFE passed through"]:::partial
        VAULT["Vault wrapped credentials"]:::implemented
        SUPPORT["ESO secrets and object storage<br/>provider-specific infrastructure"]:::external
    end

    UI -->|HTTPS| API
    CLI -->|HTTP for seed, demo| API
    CLI -->|ARTIO_ORCHESTRA_POSTGRES_DSN| PGREG
    IDP -->|RS256 bearer and JWKS| AUTH
    AUTH -.-> API
    API --> PGREG
    SCHED --> PGREG
    CONSUMERS --> PGREG
    AUX --> PGREG
    SCHED --> DISPATCH
    DISPATCH -->|Avro work dispatch| WORK
    WORK -->|SASL_SSL| AGENT
    AGENT --> LOCAL
    LOCAL --> GENERIC
    GENERIC --> DRIVERS
    DRIVERS --> PODS
    DRIVERS --> CLOUD
    CLOUD_ID -.-> DRIVERS
    VAULT --> DRIVERS
    AGENT -->|outcome progress and final| OUTCOME
    OUTCOME --> CONSUMERS
    AGENT -. "heartbeat code path" .-> HEARTBEAT
    HEARTBEAT -.-> CONSUMERS
    GENERIC --> CHILD_META
    SUPPORT -.-> AGENT
```

The only Master-to-Child link is the message bus: Kafka, or the same contract over
PostgreSQL where a deployment asks for it (ADR 0002). The diagram shows one Child plane;
deployments repeat it per project or cloud boundary. Master Airflow metadata,
provider secret stores, and artifact stores are supporting infrastructure rather
than communication paths.

## Implemented paths

| Path | Status | Evidence |
| --- | --- | --- |
| Authoring and operations | Implemented | `ui/src/App.tsx`, `master/src/artio_orchestra_master/api.py`, `tools/artio_orchestra_cli/app.py` |
| Global schedule to dispatch | Implemented | `master/src/artio_orchestra_master/app.py`, `scheduler_loop.py`, `scheduler.py`, `dispatcher.py` |
| Kafka contracts and clients | Implemented | `schemas/`, `libs/artio_orchestra_core`, `libs/artio_orchestra_kafka` |
| Child execution and reporting | Implemented | The Agent's journal in PostgreSQL preserves run identity, remote handles, how a job ended and completed-message deduplication across restarts and replicas |
| Runtime launch | Partial | Local jobs: implemented. Managed jobs: handles are persisted and resumed after a restart, and a submission is repeated only where the service recognises it or the job can be looked for; not validated live, and three of nine can be enabled from the chart (G23) |
| Outcomes, actions, and health projection | Implemented | `outcomes.py`, `actions.py`, `heartbeats.py`, and their tests |
| Migration importers | Implemented subset | AutoSys, Control-M, and Tidal importers reject unsupported semantics explicitly. Exercised by original fixtures written for this repository: an autorep-style JIL dump (comment banners, `insert_machine` blocks, split `job_type` lines, box containers as no-op markers with STARTED edges, word operators, minute-threshold alarms) and Control-M Automation API-style JSON (`Defaults.Job` scoping, `SubFolder` nesting, `Type:Flow` sequences as SUCCESS edges, `FilePath`/`FileName` spellings, MonthDays+WeekDays compiled to exact cron, If blocks mapping Mail→NOTIFY and corrective Run→FORCE_DOWNSTREAM). Remaining known rejects: AutoSys `notrunning()` gates and nested mixed-logic conditions; Control-M corrective actions on manually-ordered jobs — each with actionable messages. |
| Kafka deployment | Implemented | Strimzi cluster, work/outcome/heartbeat topics, and directionally scoped ACL users are Helm-managed |
| Master PostgreSQL | Implemented | Every Master-owned store, scheduler leadership, retention metrics, and consumer retry state lives in PostgreSQL; the API and all daemons use one storage factory and refuse to start without `ARTIO_ORCHESTRA_POSTGRES_DSN` |
| External Secrets | Implemented contract; the rest is external | All provider overlays satisfy one validated Secret contract; operator installation and remote stores are external |

## Prioritized gaps

| ID | Priority | Gap | Impact | Closure criterion |
| --- | --- | --- | --- | --- |
| G1 | Closed | **All Master-owned persistence supports PostgreSQL.** Registry, schedules, dispatch ledger/outbox, scheduler state, actions, audit, calendars, notifications, run requests, heartbeats, retention metrics, leader leases, and consumer retries use one backend factory. | PostgreSQL is the only Master storage; the SQLite and split modes and the SQLite transfer tooling have been removed. | Closed by version-fenced migrations, PostgreSQL transaction adapters, cross-connection claim tests, and secret-backed Helm wiring tested against PostgreSQL 17. |
| G2 | Closed | **Production API authentication uses rotating asymmetric OIDC keys.** RS256 bearer signatures are verified from a cached JWKS with immediate unknown-`kid` refresh; issuer, audience, time, subject, project, and role claims drive authorization and audit identity. | Production callers cannot impersonate operators with headers or an HMAC secret when JWKS mode is enabled. | Closed by JWKS rotation/rejection tests, API principal integration, HTTPS-only JWKS chart validation, and `jwks` as the production Helm default; header/HMAC modes remain explicit compatibility options. |
| G3 | Closed | **Heartbeat Kafka deployment is complete.** The chart provisions `artio-orchestra.<tenant>.child-heartbeats`, Agent-write/Master-read topic ACLs, and the Master consumer-group ACL. | Child health now has a deployable Strimzi path. | Closed by rendered chart assertions and `tests/deployment/test_kafka_chart.py`; broker behavior remains part of G9. |
| G4 | External | **Cloud identity lifecycle ports and provider reference validation are complete, with an executable acceptance harness.** IRSA, GKE Workload Identity, Azure Workload Identity, SPIFFE, and Vault have bounded mint/renew/revoke contracts with expiry enforcement and audit-safe handles. `deploy/iam/` documents each provider's trust-plane resources, and `ci/livecheck_credentials.py` runs live credential round-trips (full Vault mint→unwrap→renew→revoke; ambient-identity expiry proofs for IRSA/GKE-WI/Azure-WI) that fail closed on missing configuration or unbounded credentials. | Live SDK implementations and credentialed integration environments belong to each deployment's cloud account and trust plane; the harness makes that acceptance executable rather than manual. | Repository work plus harness is complete; run `ci/livecheck_credentials.py` per environment against real IAM after trust wiring. |
| G5 | Closed | **PostgreSQL-backed scheduler ownership is fenced and horizontally deployable.** Every scheduler/state/retry record is shared, pod-unique owners acquire expiring leases, and dispatch claims remain the duplicate-dispatch backstop. | Control pods roll and may run multiple replicas. | Closed by cross-connection lease/claim tests against PostgreSQL 17 and the volume-free Helm control pod. Installed pod-kill drills are part of G9 system acceptance. |
| G6 | Closed | **The database boundary is explicit.** Kafka is the default Master/Child communication bus; PostgreSQL may persist Master control-plane state and isolated Airflow metadata, but never cross-plane messages implicitly. An explicit, secret-backed `ARTIO_ORCHESTRA_TRANSPORT=postgres` deployment option runs the identical MessageBus contract over PostgreSQL for non-Kafka workspaces (see [ADR 0002](adr/0002-postgres-transport-fallback-and-shared-agent-journal.md)). | Persistence work has one authoritative boundary without weakening Child isolation, and non-Kafka deployments no longer require an exception to the specification. | Closed by the amended master specification, [ADR 0001](adr/0001-kafka-and-postgresql-boundaries.md), and [ADR 0002](adr/0002-postgres-transport-fallback-and-shared-agent-journal.md). |
| G7 | External | **Portable single-writer PostgreSQL provisioning is complete.** The chart provides PostgreSQL 17, TLS, secret-backed credentials, persistent storage, network policy, scheduled backups, retention, and restore verification. | Production HA, encrypted off-cluster export, and cloud database lifecycle depend on the selected managed service/operator and storage account. | Repository provisioning is complete; managed-cloud modules, HA failover, and off-cluster recovery drills are deployment-owned acceptance criteria. |
| G8 | Closed | **Production observability is defined and exposed.** The Master API serves Prometheus text metrics, W3C trace context, and structured JSON logs; worker freshness/failure counters, SLOs, alerts, and a Grafana dashboard are versioned with the deployment. | Dispatch latency, stuck runs, stale Children, and consumer lag still require broker-specific scrape integration where Kafka exporter metrics are deployed. | Closed by shared trace propagation, API/worker metrics, optional Prometheus ServiceMonitor, structured logs, SLO/runbook documentation, alert rules, dashboard queries, and focused runtime/artifact validation. |
| G9 | Closed | **One broker-backed orchestration path is asserted on an installed two-node kind cluster.** The preflight installs Strimzi, waits for a three-broker Kafka, mints ephemeral SCRAM/TLS and database credentials from the operators that own them, installs PostgreSQL/Master/Agent, and then authors an environment, job, and schedule through the API, requests a run, and waits for the terminal outcome in the projection the console reads. | Child Airflow is not installed by the smoke, so the KubernetesPodOperator path is still covered only by rendered-chart assertions. kind's default CNI does not enforce NetworkPolicy, so G17 rules render but are not exercised. | Closed by `ci/smoke-kind.sh` and `ci/smoke_assert.py`, which fail closed on a missing heartbeat, an undispatched request, or a non-`SUCCESS` outcome. The run is matched by dispatch message ID so a stale run cannot satisfy it. Two product defects found by this path are fixed: resumable executions are now advanced by the agent instead of relying on record redelivery, and the PostgreSQL chart no longer runs its container as root with all capabilities dropped. |
| G10 | Closed | **Release and recovery automation is implemented.** Version tags publish multi-platform Master/Agent images and OCI charts to GHCR with SBOM, provenance, and keyless signatures. Master state is recovered from PostgreSQL backups (the PostgreSQL chart's scheduled dumps and restore verification, or a managed service). | Releases and state recovery have executable, reviewable paths rather than manual recipes. | Closed by real container builds/runtime smokes, release workflow validation, and the PostgreSQL chart's backup and restore-verification jobs. |
| G11 | Closed | **Child execution recovery and request identity contracts are complete.** The journal preserves run identity, deduplication, and remote handles; native reconciliation is used where providers expose it, while residual invocation services receive an immutable request identity for workload enforcement. | Provider APIs that expose no execution lookup require the invoked workload to enforce the documented idempotency key. | Closed for repository responsibility by crash-window tests, deterministic reconciliation for Databricks/Dataproc/Glue/Dataflow/EMR, and explicit request identity propagation for Lambda, Cloud Functions, Synapse, and Azure Functions. |
| G12 | Closed | **Master dispatch uses a durable outbox and recoverable claims.** Scheduled IDs are deterministic; resolved dispatch bytes are idempotently queued, slot and delivery claims expire, and broker-confirmed sends are recorded. | Work is not permanently stranded by a scheduler crash; a crash after broker acceptance can still redeliver the same message ID. | Closed for at-least-once delivery by `PostgresDispatchOutbox`, `DispatchPublisher`, production scheduler wiring, and crash-boundary tests. G11 must deduplicate that permitted redelivery durably. |
| G13 | Closed | **Active executions have a durable cancellation path.** The API derives ownership from persisted run and dispatch records, queues an idempotent typed command in the Master outbox, and the owning Agent restores persisted remote handles or terminates local process groups before reporting `CANCELLED`. The Runs page exposes a confirmed cancel action only for active remote executions. Late commands preserve naturally completed outcomes without invoking provider cancellation. | Local process cancellation state is process-local; an Agent restart before the work record is acknowledged relies on the durable execution journal and does not resume the terminated process. | Managed-runtime cancellation, interruptible local subprocesses, project control topics, scoped ACLs, terminal reconciliation, UI controls, and race regression coverage are implemented. |
| G14 | Closed | **Kubernetes health checks distinguish process life, dependency readiness, and worker progress.** The API exposes process-only liveness and side-effect-free readiness reads across all API stores; Agent, scheduler, outcome, and notification loops atomically heartbeat after successful cycles. | Kubernetes no longer treats OpenAPI schema delivery or a running but blocked worker process as healthy. | Closed by `/health/live`, `/health/ready`, `artio_orchestra_core.health`, configurable stale thresholds, startup/exec probes, focused failure tests, rendered assertions, and Helm lint. Kafka and full installed-system failures remain covered by G8/G9. |
| G15 | Closed | **Terminal and repeatedly failing records have a governed quarantine path.** Work, cancellation, outcome, and heartbeat consumers immediately quarantine malformed contracts and topic-identity violations. Retryable processing failures persist attempts by Kafka record identity, apply configurable capped exponential backoff across restarts, and quarantine only after the durable budget is exhausted. A tenant-scoped operator principal and CLI inspect or replay records with namespace validation, redacted metadata, and publish-before-ack replay. | Broker-backed validation runs in CI against a real Kafka service; installed Strimzi behavior and full multi-service smoke coverage remain part of G9. | Closed by typed contract/topic quarantine, durable retry state, bounded backoff, redacted inspect/replay, scoped ACLs, and real Kafka integration tests for malformed records and retry exhaustion. |
| G16 | Closed | **Retention and recovery are governed across all process-owned stores.** Completed executions, broker-confirmed `SENT` dispatches, `SENT` notifications, old audit records, terminal scheduler runs, consumed scheduler events, and released reservations are deleted before timezone-aware cutoffs in bounded batches; active, pending, and claimed rows are excluded where applicable. Cleanup is scheduled in the Agent execution loop, Master outcome-consumer, scheduler, and notification-delivery loops, with shared PostgreSQL-backed counters exposed at `/metrics`. Latest scheduler outcomes, signals, heartbeats, and outcome-message identities are explicitly retained as compact live projections because they drive dependency, health, and duplicate-action correctness. | The retention policy requires operators to run encrypted PostgreSQL backup/restore drills before exceptional retention changes; this is documented in `docs/retention.md` and remains an operational runbook rather than an automatic archive service. | Closed by bounded per-domain purges, process-owned scheduling, shared metrics, explicit live-projection exclusions, and archive/restore policy with integrity-check and recovery-drill requirements. |
| G17 | External | **Repository network policy is complete.** Agent and Master ingress is default-deny, API callers are selector-scoped, and opt-in egress permits only DNS plus validated CIDR/port/protocol rules. | Destination CIDRs and FQDN-capable CNI behavior vary by cluster, provider, Kafka endpoint, artifact store, and managed runtime. | Repository work is complete; production allowlists and connectivity tests are environment-owned acceptance criteria under G9. |
| G18 | External | **Commercial packaging is a product/legal decision, not a latent runtime requirement.** The Business Source License 1.1 ([LICENSE](../LICENSE); production use is free for organizations with fewer than 50 employees and less than US$50 million in annual revenue, others need a commercial licence, and each version converts to Apache-2.0 four years after its first public release) preserves subscription, perpetual, managed-service, and dual-license options without silently enforcing an unapproved model. | Entitlements, quotas, billable events, privacy boundaries, grace periods, and support overrides cannot be defined correctly without an approved commercial policy. | No runtime enforcement will be added until XogtaTech approves a packaging and metering specification; that decision creates a new product milestone rather than an engineering gap in the orchestration core. |
| G19 | Closed | **PostgreSQL transport fallback is selectable in production surfaces.** `ARTIO_ORCHESTRA_TRANSPORT` (kafka default, postgres opt-in) switches Master outcome-consumer/scheduler and Agent to `PostgresBus`: per-group offsets, expiring claim leases taken one replica at a time, offsets published in order, acknowledgements that commit only up to the first unacknowledged message, lease-expiry redelivery, consumed-only purge, and lag metrics — all verified against PostgreSQL 17 including a four-replica competing-consumer drill. Both Helm charts select transport and read the bus DSN from a Secret. | Mature PostgreSQL workspaces without Kafka can deploy Artio Orchestra without standing up a broker; ADR 0002 records the boundary amendment. | Closed by live-PostgreSQL integration tests (delivery order, competing replicas, lease-expiry redelivery, purge safety), app-level settings tests for both processes, an installed-outcome end-to-end over the database bus, and chart schema enforcement (`kafka` + `replicas>1` is rejected). Load behavior beyond functional drills is part of G21's follow-on operational acceptance. |
| G20 | Closed | **Agents scale beyond one replica in postgres mode on a shared journal.** `PostgresExecutionStore` keeps the agent's execution journal on shared PostgreSQL (run identity, remote handles, deduplication, preemption/resume state), so replicas of one logical agent observe each other's executions across failover; consumer-retry history (`agent_consumer_retries`) and synchronous-invocation result caches (`agent_managed_results`) are equally shared, so pod reschedules preserve retry budgets and in-flight invocation outcomes. The agent chart gates replica counts by transport and mounts ephemeral per-pod state in postgres mode because durable state is external. | Pod rescheduling no longer strands run identity, remote handles, retry budgets, or sync-invocation results on a node-bound PVC; standby replicas take over claimed work after lease expiry. | Closed by cross-replica store tests against PostgreSQL 17 (retry-budget accumulation across pod death, managed-result round-trip plus purge) and rendered/schema chart assertions. |
| G21 | Closed | **Scheduler throughput and contention are exercised at load, not just constructed correctly.** Cron triggers jump match-to-match instead of probing every elapsed minute (a year-long cold catch-up dropped from ~25s to ~17ms per job); jobs evaluate in descending priority order with stable registration-order tie-breaking. `tests/performance/test_stress.py` drives 10,000 schedules through cold evaluation and fleet-wide catch-up inside explicit time budgets, races two scheduler loops against one ledger asserting zero double-dispatch, and fences three concurrent coordinator-lease contenders. Scheduling is partitioned by Agent: replicas split the scheduling units between them under per-unit leases, and `tests/unit/test_scheduler_partitions.py` runs two partitioned replicas concurrently and asserts every due slot dispatched exactly once. | The 10k-schedule fleet case now has a measured regression budget (~3.3s total for cold+catch-up) rather than an unbounded brute-force path; concurrent leaders are tested against PostgreSQL. | Closed by the performance suite passing in CI. Sustained multi-day operation, broker lag under producer storms, and multi-replica PostgreSQL leader drills remain installed-environment acceptance criteria under G9. |
| G22 | Closed | **SLA completion deadlines escalate instead of failing silently.** When running work passes `must_complete_by`, the scheduler loop raises a webhook-deliverable notification through the existing outbox; notification identity is derived deterministically from tenant/project/job/deadline so repeated evaluations, restarts, and leader failovers collapse into exactly one record. | Operators get a delivery-path alert on deadline breach rather than discovering it in history; escalation does not depend on process memory. | Closed by dedupe tests (three consecutive breaches yield one PENDING notification), idle-fleet non-escalation tests, and scheduler application wiring. Automatic kill/renice of breaching work remains deliberately unimplemented pending product approval. |
| G23 | Partial | **Managed jobs are not validated against live services, and most cannot be enabled as shipped.** There are adapters for nine services. The Agent builds those for Lambda, Glue, and EMR from `agent.managedRuntimes`, with an image that has the `aws` extra (the published one has not). Databricks, Dataproc, and Synapse need a client built in code, which the Agent's own entry point has no place for; Dataflow, Cloud Functions, and Azure Functions have no name to enable them by. | A job for a runtime that the Agent does not have ends as `FAILED`. First contact with real endpoints will show differences in fields, pagination, and errors that fakes cannot. | Wire the other six from configuration, publish an image with the SDKs, and run each against an account of its service. |
| G24 | Open | **A vault token or cloud credentials are not renewed while a job runs.** A vault token lasts an hour at most, from the dispatch. | A job that still reveals values after that fails, and so does one that waited longer for its file. Its error says that the token had expired. | The design in [identity-exchange.md](design/identity-exchange.md#a-run-longer-than-its-token): the Agent asks, the Master mints, the Agent replaces the file. |
| G25 | Open | **No shipped driver reports a preemption.** The fallback from a spot pool to an on-demand one is implemented and tested, and starts from a `PreemptionNotice`, which only a driver of a deployment's own can send. | With the shipped drivers, a job whose spot machine is taken away ends as any job that was killed. `SPOT_FIRST` still takes the on-demand pool when the spot pool is full. | A driver that turns a provider's signal into the notice, and a run with real reclamation. |
| G26 | Open | **A dispatch that fails five times in the Agent leaves its run open.** That is a fault of the Agent's host, such as a full disk. The dispatch goes to the dead letters, where a replay runs it, and nobody is told. | The run stays `RUNNING` and keeps its job's slot until somebody replays the dead letter. | Decide whether such a run ends as `FAILED` or is alerted on, and show dead letters in the console. |
| G27 | Open | **A Lambda function has 90 seconds.** It is invoked and waited for in one request, and the Agent does nothing else meanwhile. | A longer one goes on at AWS and its run ends as `FAILED`, saying that its end is not known. | Wait for the answer beside the Agent's loop. |

## Recorded decision: PostgreSQL boundary

The specification's earlier phrase “Postgres is only each Airflow's local metadata
DB” correctly rejected using a database as the Master/Child queue, but it also
forbade the new Master registry backend literally. ADR 0001 records the amended
invariant:

> Kafka is the only communication bus between Master and Children. PostgreSQL
> may persist Master control-plane state and each Airflow instance's metadata;
> it must never transport work dispatches, outcomes, or heartbeats.

ADR 0002 adds the one exception: a deployment without Kafka can run the bus over
PostgreSQL, by choosing it (`ARTIO_ORCHESTRA_TRANSPORT=postgres`).

## Next architecture milestones

G23 to G27 are open; the others are Closed or External.

1. **Exercise the extended dependency model in an installed cluster.** Group dependencies
   (every member of a `group_id` must satisfy the condition) and multi-event triggers (any
   of several events releases the schedule) are implemented, unit- and API-tested, and
   surfaced in the console. They have not yet been proven on the kind path, whose images
   predate them.
2. **Hand the External gaps to their owners.** Cloud identity SDKs, IAM resources, and trust
   policies (G4); managed PostgreSQL HA and off-cluster backup recovery (G7); per-environment
   network allowlists and connectivity tests (G17); an approved commercial packaging and
   metering policy (G18). None of these are latent code defects.
3. **Keep the register honest.** Re-verify a Closed gap whenever the tests cited as its
   evidence move, and extend the broker-backed and PostgreSQL integration suites as new
   Master-owned stores appear.