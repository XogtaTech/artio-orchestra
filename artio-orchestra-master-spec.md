# Artio Orchestra — Master Design Specification

> **Code name:** Artio Orchestra · **Purpose:** a controlled, multi-Airflow central
> orchestration engine that runs jobs **without writing a DAG per job**.
> This is the single authoritative brief. It consolidates the design docs
> (`design/*`) into one self-contained spec for an implementing agent.

---

## 0. How to use this document

You are building Artio Orchestra from this spec. Everything the platform must reason about is
defined here. Where a section says **INVARIANT**, treat it as a hard constraint —
violating it defeats the product's purpose. Where it says **OPEN**, the decision is
not yet final; scaffold for it and flag assumptions. Section 14 gives a suggested
build order.

---

## 1. Vision & core principle

Artio Orchestra centrally orchestrates jobs across many Airflow instances and many clouds
from one control plane, giving users an enterprise-scheduler experience
(Tidal / Control-M / Autosys-like) — **but no team ever hand-writes an Airflow DAG
for their job.** Instead:

- Users **define** jobs, schedules, dependencies, and targets in a UI.
- A **single generic, attribute-driven DAG** executes any job from those definitions.
- Job-specific logic lives in the team's own **code/containers**, never in a DAG.

**INVARIANT (the whole point):** adding/renaming a job's custom parameter changes
no DAG and no platform code; adding a new *platform* capability changes the one
generic DAG exactly once, and every job gains it.

---

## 2. Core concepts (from the original ①–⑤ sketches)

- **① Master / Child architecture:** a central **Master Airflow** fans out to
  per-project **Child Airflows**; children trigger jobs and return a **job outcome
  + payload** upward.
- **② Delegation chain:** Master account → **Child management account** → runtime
  accounts. Authority is delegated downward, scoped, never shared wholesale.
- **③ Payload (Master → Child):** child/project details + job-needed details.
- **④ Job outcome (Child → Master):** job details + job outcomes + downstream
  outcome needs.
- **⑤ Parsing + scheduling UI:** master/child parse downstream outcomes; a UI for
  fundamentals and for job scheduling comparable to Tidal / Autosys / Control-M.

Roles restated in scheduler terms: **the central UI + Master = the scheduler
console/engine; the Children = the scheduler agents.**

---

## 3. Architecture & topology  — DECIDED

Hub-and-spoke, with the hub kept safe:

- **Master control plane → on-prem.** Single, hardened, long-lived, inside the
  security perimeter. It is the authoring surface, the global scheduler, the
  dispatcher, and the root of ②.
- **Child / agent execution planes → anywhere.** One per project (or per cloud),
  disposable/replaceable, running on-prem or on AKS / GKE / EKS — wherever the data
  and compute live.

Master and Children communicate **only over Kafka** (§6). They never import each
other's code; they share only `schemas/` and `libs/`.

---

## 4. Identity & delegation (②)  — PARTLY OPEN (keystone)

The ② chain, made concrete by **Target Environments** (§11): the Master delegates
to a Child management identity, which assumes a **short-lived, scoped runtime
account** that lives inside a specific cluster or dedicated cloud project.

- Pluggable cloud identity providers: **IRSA** (EKS), **Workload Identity** (GKE),
  **Azure AD Workload Identity** (AKS), **Vault/SPIFFE** (on-prem).
- `runtime_identity_ref` is resolved from the Target Environment, overridable per
  job when a narrower identity is needed.

**OPEN:** the full credential-minting/rotation model (`libs/artio_orchestra_identity`) is the
one design piece not yet finalized. Build the interface; flag TODOs.

---

## 5. Kubernetes & multi-cloud  — DECIDED

Everything runs on Kubernetes so the same platform runs unchanged on-prem and on
all three clouds.

- Deploy each Airflow via the official **Airflow Helm chart** (one release each).
- **KubernetesExecutor** (per-task pods) + **triggerer** (deferrable operators for
  long remote waits).
- "Runs on K8s" is ~80% of portability. The remaining ~20% is cloud-specific glue
  that MUST sit behind pluggable interfaces, never hard-coded:
  - **Metadata Postgres** (per-Airflow) — managed (RDS/Cloud SQL/Azure DB) or in-cluster.
  - **Object storage** — S3 / GCS / Azure Blob / MinIO (`libs/artio_orchestra_storage`).
  - **Secrets** — External Secrets Operator over Secrets Manager / Key Vault /
    Secret Manager / Vault (`libs/artio_orchestra_secrets`).
  - **Workload identity** (§4).
  - **Container registry** — ECR / Artifact Registry / ACR / private.
  - **Ingress** — one abstraction (e.g. ingress-nginx) across all four.
- Isolation is done with `deploy/overlays/{onprem,aks,gke,eks}`.

---

## 6. Communication — Kafka real-time bus  — DECIDED

Inter-instance communication is a **Kafka** event bus (NOT a database queue).
Real-time streaming, decoupling, durable replay, back-pressure.

- **Work dispatch:** Master **produces** ③ `work.dispatch` to a per-project/tenant
  work topic; the target Child **consumes**.
- **Outcome return:** Child **produces** ④ `outcome.final` + `outcome.progress` to
  a results topic; Master **consumes** and updates state.
- Partition by project/tenant; consumer groups give at-least-once + scale;
  per-topic ACLs from the delegated identity (a Child sees only its own topics).

**Connectivity:** brokers run **on-prem next to the Master**; cloud Children open
connections to that one hardened, mTLS + SASL endpoint (private link / VPN, strict
ACLs). One controlled surface, far better than exposing every Child's API.

**INVARIANT:** Kafka is the only Master/Child communication bus. PostgreSQL may
persist Master control-plane state and each Airflow's local metadata, but must
never transport work dispatches, cancellations, outcomes, or heartbeats. See
[ADR 0001](docs/adr/0001-kafka-and-postgresql-boundaries.md).

---

## 7. Message contract (③ / ④)  — DECIDED

Every message = a **typed standard envelope + one opaque `extra_attributes` JSON
tail**. Governed by a **schema registry** (Avro or Protobuf), **backward/forward
compatible**. `schemas/` is the source of truth.

**Standard envelope:** `message_id`, `correlation_id` (④→③), `schema_version`,
`message_type` (`work.dispatch` | `outcome.final` | `outcome.progress`),
`timestamp`, `source`/`target`, `project_id`/`tenant_id`, `extra_attributes`.

**③ standard fields:** child project details (`project_id`, `child_airflow_ref`,
`environment`); job-needed details (`job_id`, `job_type`, `priority`,
`dependencies`, `timeout`, `retries`); the launch-spec (§10); the trigger (§9).

**④ standard fields:** job details (`job_id`, `run_id`, `project_id`); job outcomes
(`status`, `started_at`, `ended_at`, `duration`, `error`, `metrics`); downstream
outcome needs (`outputs`/`artifact_refs`, `produced_datasets`, `downstream_signals`).

**`extra_attributes` rule — INVARIANT:** Airflow/the orchestrator **never parses**
it. It is forwarded to the job verbatim (env / args / mounted file) and consumed
**only by the job's own code**. Consequence: anything the platform must act on
(scheduling, routing, UI, signals) MUST be a standard field. A hot tail key
**graduates** into the standard set via a compatible schema change (schema + generic
DAG + UI updated together).

---

## 8. The generic DAG  — DECIDED, INVARIANT

Exactly **one** parametrized, attribute-driven DAG (at most one per `job_type`
family). It is an interpreter of the standard schema + a forwarder of the tail.

- Uses **every** standard execution field: `runtime_type`→driver (§10),
  `retries`/`timeout`/`priority`→run config, `runtime_identity_ref`→assumed
  identity, intra-run `dependencies`, resource pool/concurrency.
- Injects `extra_attributes` verbatim into the job.

Division of labor: the **Master scheduler** consumes the *when* fields (§9); the
**generic DAG** on the Child consumes the *how* fields. Together 100% of standard
fields are used; none ignored.

- New tail key → **zero** DAG change.
- New standard field → update the one generic DAG once.
- New runtime target/placement → one driver / one environment entry.
- **Never a per-job DAG.**

---

## 9. Scheduling & trigger model (⑤)  — DECIDED

Standard, typed scheduling fields = the **union of Tidal / Control-M / Autosys**
primitives. Five trigger types + guards + grouping:

- **T1 time/calendar:** cron or `run_times`, `days_of_week/month`, `months`,
  `business_calendar_id`, `include_/exclude_calendar`, `nth_business_day`,
  `time_zone`, `cyclic` (`within_window`, `max_runs`).
- **T2 file-watch:** `watch_path`, `file_pattern`, `event` (arrival|modify|delete),
  `min_size`, `stable_for`, `timeout`.
- **T3 job dependency:** `depends_on[{job_id, condition ∈ success|failure|done|
  started}]`, `cross_project`, `logic` (all|any). *(Extensions: exit-code +
  lookback predicates; named-condition tokens — see §12.)*
- **T4 event:** `manual` | `api` | `kafka` (topic+filter) | `variable`.
- **T5 resource/concurrency guard:** `pool`/`resource` + `amount`, `max_concurrent`
  *(+ `lock: shared|exclusive` — §12)*.
- **Guards:** `earliest_/latest_start`, `deadline`/`must_complete_by` (SLA),
  `priority`, `catchup`/`misfire_policy`.
- **Grouping:** `group_id` (Autosys box / Control-M folder / Tidal group).

**Evaluation split — INVARIANT:** the **Master** evaluates GLOBAL conditions (T1,
cross-project T3, T4, global T5) and dispatches; the **Child agent** evaluates LOCAL
conditions (T2 file-watch — must run where the file is — and local resources). The
authoring UI is identical; only runtime evaluation splits.

Business-calendar engine (`libs/artio_orchestra_calendar`) backs T1; Control-M RBC is the
parity bar.

---

## 10. Runtime launch — *what* × *where*  — DECIDED

A runtime job has two orthogonal dimensions:

- **`runtime_type` = what runs.** `python` | `jar` | `shell` | `spark` | `sql` |
  `container` | `databricks` | `lambda` | `dataflow` | `cloud_function` | `emr` |
  `glue` | `azure_functions` | … (extensible).
- **Target Environment = where it runs** (§11).

Two execution modes behind one **runtime-driver** interface
(`submit`/`poll_status`/`fetch_result`→④/`cancel`), each a thin wrapper over the
matching Airflow provider operator:

- **In-cluster (local pod)** via KubernetesPodOperator: python/jar/shell/spark-on-k8s/
  sql/container. Code arrives baked in an image or pulled via `artifact_ref`.
- **Remote / managed service** (submit-and-monitor, deferrable): Databricks, Lambda,
  Dataflow, Cloud Functions, EMR, Glue, Azure Functions.

Launch-spec standard fields: `runtime_type`, `target_environment_ref`,
`execution_mode`, `image`, `entrypoint`/`command`, `args`, `env`, `resources`,
`artifact_ref` (local), `target_ref` (remote submission params),
`runtime_identity_ref`. `extra_attributes` is the job's own params.

This is the direct analog of a scheduler's **launch code / command**.

---

## 11. Target Environments & placement  — DECIDED

The *where* is a **reusable registry item** (`master/registry`) that jobs reference
by `target_environment_ref` — never inlined per job.

- **`k8s_cluster`** — a Child cluster (on-prem or AKS/GKE/EKS); local-pod runtimes.
- **`cloud_project`** — a **dedicated GCP project / Azure subscription / AWS
  account** running managed services; strong isolation + clean billing/security.

Captured once, reused by many jobs: `env_id`, `name`, `kind`, cluster/cloud
coordinates, `region`, `endpoints`, `runtime_identity_ref` (§4), serving agent(s).

**Agent → environment is one-to-many** (an agent dispatches into several
environments; an environment may be served by >1 agent for HA). This is the
platform analog of scheduler **connection profiles / agent bindings**. Environment
+ identity together are the isolation boundary. Rebinding a job (dev→prod, or a
different cloud project) changes only the ref, not the job.

---

## 12. Scheduler migration & remaining schema gaps

Importers (`migration/{autosys,controlm,tidal}`) convert existing definitions to
Artio Orchestra job defs. The five trigger types cover the core primitives of all three.
**Close these gaps before freezing the schema:**

1. **Actions / on-event framework** (all three have it; triggers don't cover it):
   a standard `actions` field group — on `success|failure|late|sla_breach` →
   notify / rerun / force-downstream / set-signal. Standard, not `extra_attributes`.
2. **Named-condition tokens** (Control-M In/Out) — add a token form to T3 (maps to
   named Kafka signal events).
3. **Exit-code + lookback predicates** on T3 (Autosys).
4. **Resource lock mode** `shared|exclusive` on T5 (Control-M control resources).
5. **Shared business-calendar engine** (holidays/fiscal/nth-business-day).
6. Keep **placement** (where it runs) distinct from **resource pool**.

---

## 13. UI design language (⑤)  — DECIDED

Clean, fluid, **Palate-matching**; crisp and hairline-based (not frosted glass).

- **Tokens:** canvas `#FFFFFF`, rail `#F7F7F8`, hairline `rgba(0,0,0,.07)`; text
  `#1D1D1F`/`#6E6E73`/`#9A9AA0`; **accent blue `#2F6FED`**; semantics green
  `#2FA36B` / amber `#E08700` / red `#E5484D`. System font; 11px uppercase
  letter-spaced labels; radii 8/12; flat depth (hairlines + tiny shadows only);
  light + dark. **Status as colored text, not filled chips.**
- **Screens:** Runs (grouped by Target Environment — Palate "Day sheet" pattern),
  Job editor (trigger → launch → environment → guards; `extra_attributes` behind a
  JSON disclosure), Environment registry, Calendars, Dashboards.
- A single **design-token file** drives everything. Charts follow the `dataviz`
  skill with this palette.

---

## 14. Repository & suggested build order

**Monorepo** (`artio-orchestra/`): Python (orchestration/agent/drivers), TypeScript/React
(UI), Avro/Protobuf (schemas), Helm/Terraform (deploy). Structure:
`schemas/ · libs/ · master/ · agent/ · ui/ · runtime_images/ · deploy/ ·
migration/ · tests/ · tools/ · ci/ · docs/`. Each folder has a README describing
what to build.

Suggested order:

1. **`schemas/` + `libs/artio_orchestra_core`** — lock the envelope + ③/④ (with the §12 gaps
   folded in) and the registry compatibility gate.
2. **`libs/artio_orchestra_kafka` + `deploy/helm/kafka` + `deploy/kafka`** — the bus, topics,
   ACLs.
3. **`master/registry` + Target Environment model + `libs/artio_orchestra_identity` interface.**
4. **`agent/generic_dag` + `agent/drivers/local`** — prove one local runtime end to
   end (define → dispatch → consume → run → ④).
5. **`master/scheduler` + `master/dispatcher` + `agent/local_triggers`** — the T1–T5
   model with the Master/Child evaluation split.
6. **`agent/drivers/remote`** — Databricks/Lambda/Dataflow/etc. (deferrable).
7. **`ui/`** — the Palate-language console.
8. **`migration/*`** — importers per source scheduler.
9. **`libs/artio_orchestra_identity`** full model (finalize the keystone).

---

## 15. Consolidated INVARIANTS

1. No per-job DAG — one generic attribute-driven DAG.
2. `extra_attributes` is opaque to the platform; consumed only by job code; anything
   the platform acts on is a standard field.
3. Kafka is the only Master/Child communication bus; PostgreSQL may persist
  Master state and Airflow metadata, but never cross-plane messages.
4. Master on-prem (trusted hub); Children distributed (spokes); Kafka is the only
   link, one hardened endpoint.
5. Global triggers evaluated at Master; local (file-watch, local resources) at the
   Child agent.
6. Cloud-specific glue lives behind pluggable interfaces + overlays, never hard-coded.
7. `runtime_type` (what) and Target Environment (where) are orthogonal; environment
   is a reusable item; agent→environment is 1:N.
8. Schema evolves via backward/forward-compatible changes + a tail→standard
   graduation path.

---

## 16. Open items

- **② identity model** — full credential minting/rotation (§4). *Keystone, not yet
  designed.*
- **§12 schema gaps** — resolve before schema freeze.
- **Kafka distribution/broker placement** — Strimzi vs Redpanda; confirm on-prem
  brokers.
- **PostgreSQL provisioning** — managed-first vs portable in-cluster for Master
  state and isolated per-Airflow metadata databases.
- **Container registry** — central vs per-cloud with replication.

---

*Derived from: artio-orchestra-fundamentals-sketches, artio-orchestra-kubernetes-deployment,
artio-orchestra-message-contract, artio-orchestra-scheduling-model, artio-orchestra-scheduler-mapping,
artio-orchestra-runtime-launch, artio-orchestra-repo-structure, artio-orchestra-ui-design-language. This master
spec is the authoritative brief; the individual docs hold the full rationale.*
