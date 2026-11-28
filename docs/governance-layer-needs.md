# Governance Layer Needs

**Status:** Artio Orchestra foundation implemented; no external component migration authorized yet

**Owner:** Artio Orchestra control plane

**Applies to:** Artio Orchestra, xogtatech-platform, etl-engine, gomainframe, and optional Artio DR

**Domain profile:** Open Contracting Data Standard (OCDS)

## 1. Purpose

Artio Orchestra is the connecting control plane for XogtaTech runtimes. The governance
layer must let those runtimes remain independently deployable while presenting
one operational, audit, policy, lineage, and evidence model to operators.

The first implementation milestone is therefore a set of shared contracts, not
a new data-processing service. Components continue to own their native work:

| Component | Native responsibility |
| --- | --- |
| gomainframe / copyparq | Mainframe decode and faithful Parquet materialization |
| pullparq | Source-side extraction, bounded watermarks, and extraction evidence |
| cloudcopy | Transfer across the on-premises/cloud trust boundary |
| pushparq | Destination-side verification and raw Iceberg commits |
| etl-engine | Spark transformations, business quality, CDC/SCD2, and curated targets |
| Artio Orchestra | Scheduling, identity, placement, policy, approvals, correlation, and operations |
| Artio DR | Optional replication, recovery, and RPO/RTO evidence |

The governance layer standardizes what these components report and how policy
acts on it. It must not absorb their data-plane algorithms.

## 2. Governing Principles

1. **Artio Orchestra is the control-plane authority.** It owns global identity,
   authorization, scheduling, policy decisions, approvals, and the unified
   operational projection.
2. **Native manifests remain authoritative evidence.** Artio Orchestra stores a compact,
   typed summary and an immutable reference; it does not translate away the
   detail needed to independently verify a component run.
3. **Trust zones remain separated.** Extraction, transfer, cloud ingestion, ETL,
   and DR run with different environment bindings and least-privilege identities.
4. **Anything Artio Orchestra acts on is typed.** Governance fields cannot be hidden in
   Artio Orchestra's opaque `extra_attributes` tail.
5. **Every mutation is attributable and replay-safe.** Definitions, approvals,
   dispatches, cancellations, policy overrides, artifact production, and
   replays carry actor, reason, time, and correlation identity.
6. **Standards are profiles, not slogans.** A standard is pinned to a version,
   validated in CI, and accompanied by an explicit mapping and extension list.
7. **Removal follows migration evidence.** Existing code is removed only after
   an owner is selected, compatibility is proved, consumers migrate, and a
   deprecation window closes.

## 3. Architecture Boundary

```mermaid
flowchart LR
    subgraph ONPREM[On-premises trust zone]
        GM[gomainframe / copyparq]
        PULL[pullparq]
        GM --> PULL
    end

    subgraph BOUNDARY[Transfer identity]
        COPY[cloudcopy]
    end

    subgraph CLOUD[Cloud trust zone]
        PUSH[pushparq]
        RAW[Raw Iceberg]
        ETL[etl-engine]
        CURATED[Curated Iceberg / Delta]
        PUSH --> RAW --> ETL --> CURATED
    end

    PULL -->|sealed extraction artifact| COPY
    COPY -->|verified transfer artifact| PUSH

    ARTIO_ORCHESTRA[Artio Orchestra governance and orchestration] --> GM
    ARTIO_ORCHESTRA --> PULL
    ARTIO_ORCHESTRA --> COPY
    ARTIO_ORCHESTRA --> PUSH
    ARTIO_ORCHESTRA --> ETL

    GM -. evidence .-> ARTIO_ORCHESTRA
    PULL -. evidence .-> ARTIO_ORCHESTRA
    COPY -. evidence .-> ARTIO_ORCHESTRA
    PUSH -. evidence .-> ARTIO_ORCHESTRA
    ETL -. evidence .-> ARTIO_ORCHESTRA
```

Artio Orchestra passes immutable artifact references between jobs. It must not copy data
through the Master, expose source credentials to cloud jobs, or give an
on-premises extractor catalog mutation rights.

## 4. Canonical Governance Model

The following resources form the platform vocabulary. Each has a versioned
schema and a stable identifier.

### 4.1 Dataset

A logical governed data product independent of its physical copies.

Required concepts:

- `dataset_id`: tenant-unique and stable across environments;
- tenant, project/domain, owner, steward, and support contact;
- business name, description, tags, criticality, and lifecycle state;
- classification and handling labels, including PII or regulated status;
- authoritative source and allowed residency regions;
- declared schema contract and compatibility policy;
- retention, legal hold, and deletion policy;
- physical locations by environment and zone;
- producers, consumers, quality objectives, freshness objective, and DR policy.

### 4.2 Dataset Version

An immutable logical version produced by a run. It links a dataset to one or
more physical artifacts and records schema fingerprint, source window,
producer definition version, and publication time.

### 4.3 Artifact

An immutable physical or logical run output. Initial kinds are:

- `raw_file_set` and `parquet_manifest`;
- `transfer_manifest`;
- `iceberg_snapshot` and `delta_version`;
- `quality_report`, `lineage_event`, and `execution_plan`;
- `dr_checkpoint`, `verification_report`, and `restore_report`;
- `ocds_release_package` and `ocds_record_package`.

An artifact reference includes its URI, media type, digest algorithm and value,
size where meaningful, schema fingerprint, producer run, creation time,
retention class, and encryption classification. Credentials never appear in an
artifact reference.

### 4.4 Operation and Run

Canonical operation types are `DECODE`, `EXTRACT`, `TRANSFER`, `INGEST`,
`TRANSFORM`, `VERIFY`, `REPLICATE`, `RESTORE`, and `PUBLISH`.

A Artio Orchestra workflow run contains component runs. A component run retains its
native ID but must also carry Artio Orchestra's tenant, project, workflow run,
correlation, causation, trace, environment, component, and definition-version
identities.

### 4.5 Evidence Event

Every component emits compact lifecycle evidence using a shared envelope:

- event ID, schema version, type, and UTC occurrence time;
- tenant/project and Artio Orchestra correlation/causation IDs;
- component name/version and native run ID;
- operation type, status, environment, and identity audit handle;
- input and output artifact references;
- produced and consumed dataset-version references;
- metrics, policy-result references, lineage references, and native manifest;
- stable error code, category, retryability, and sanitized details.

The envelope is carried on Kafka. Native evidence is written to immutable
object storage before the terminal event is published.

### 4.6 Policy and Decision

Policies are versioned, scoped, deterministic rules. A decision records the
policy and version, input facts, outcome, reason codes, evaluator version,
time, and any override actor and justification.

Evaluation points are:

- definition admission;
- pre-dispatch authorization;
- pre-transfer boundary crossing;
- pre-commit schema and quality gates;
- post-run SLA, completeness, lineage, and DR checks;
- publication approval, including OCDS publication.

### 4.7 Lineage

Lineage must distinguish jobs, datasets, dataset versions, artifacts, and
columns. Job dependency graphs are not substitutes for data lineage.

The common model records:

- source and destination dataset versions;
- transformation definition and commit digest;
- column origin, transformation, and indirect/filter influence;
- operation and Artio Orchestra run that asserted the edge;
- native OpenLineage event reference where available.

### 4.8 Audit Record

The audit log is append-only and records operator and service actions. It must
cover definition changes, policy changes, identity/environment binding,
approvals, dispatch, cancellation, retry, replay, quarantine handling,
retention actions, evidence access, and administrative export.

Audit records require actor type and ID, authenticated principal, tenant and
project, action, resource type and ID, before/after digests, request and trace
IDs, source address where permitted, UTC time, outcome, reason, and WORM archive
reference. Secrets and opaque job payloads are never copied into audit data.

## 5. OCDS Conformance Profile

OCDS governs contracting data publication. It does **not** replace the generic
platform audit or evidence schemas. The governance layer applies OCDS only to
datasets declared with the `ocds` domain profile.

### 5.1 Profile Registration

An OCDS dataset registration must declare:

- the exact OCDS schema version, not `latest`;
- publisher identity, publication policy, license, and publication URL;
- the publisher's registered OCID prefix;
- base language and any translated fields;
- enabled community and local extensions, each pinned to a version and URL;
- source-to-OCDS field mapping and codelist mapping versions;
- publication cadence, retention, correction, and withdrawal policy;
- release-package, record-package, API, bulk-download, and CSV availability.

### 5.2 Identity and History

- `ocid` uniquely identifies one contracting process and uses the publisher's
  registered prefix.
- Every release has a unique release `id`, publication `date`, and applicable
  release `tag` values.
- Source events are retained as immutable releases. Corrections and amendments
  create new releases; they do not overwrite historical releases.
- Compiled records are reproducible from their releases using the OCDS merge
  rules. The implementation must be tested against the official merge behavior
  or OCDS Merge test cases.
- Internal dataset/run IDs are linked to `ocid` and release IDs but never replace
  them in published data.

### 5.3 Contracting Process Coverage

The field mapping covers the applicable stages: planning, tender, award,
contract, and implementation. It also documents unsuccessful processes,
framework agreements, amendments, milestones, organizations, buyers,
suppliers, beneficial ownership links, documents, and finance-related linked
standards where those concepts exist in the source.

No field is placed in an extension merely for convenience. Existing OCDS fields
and codelists are considered first. Local extensions require documentation,
schema, codelists where relevant, versioning, and governance approval.

### 5.4 Serialization and Validation

- Published JSON follows I-JSON (RFC 7493) and UTF-8 requirements.
- Publication occurs in valid OCDS release packages or record packages.
- Package metadata and every release validate against the pinned base schema
  plus pinned extensions.
- JSON is the canonical publication. CSV/spreadsheet serializations are derived
  and tested for round-trip semantic fidelity where supported.
- Bulk download and machine API access are provided; API pagination uses the
  applicable OCDS extension when enabled.
- CI runs local structural validation and representative semantic checks.
  Release candidates are also checked with the OCDS Data Review Tool or an
  equivalent validated bulk workflow.
- Test data is realistic and date/value coherent across process stages.

### 5.5 OCDS-Specific Governance Evidence

Each publication records:

- source dataset versions and extraction windows;
- mapping and codelist mapping digests;
- base schema and extension versions;
- release and record counts, distinct OCIDs, and stage coverage;
- structural and semantic validation results;
- merge-tool/version evidence for records;
- publication URI, package digest, license, publication date, and publisher;
- correction, amendment, and withdrawal links;
- approval decision and approving actor.

## 6. Common Technical Standards

The first design phase must select and pin profiles for:

| Concern | Required direction |
| --- | --- |
| Time | RFC 3339 UTC on the wire; original source zone retained as metadata |
| JSON | I-JSON-compatible UTF-8 for public and cross-language contracts |
| Schema | Avro for Artio Orchestra Kafka messages; JSON Schema for stored/public documents |
| Trace | W3C Trace Context propagated through every dispatch and outcome |
| Events | CloudEvents-compatible event metadata or a documented equivalent mapping |
| Lineage | OpenLineage-compatible run/job/dataset identifiers and facets |
| Identity | OIDC principal identity plus stable non-secret workload audit handle |
| Digests | Algorithm-qualified digests; SHA-256 baseline |
| Errors | Shared category, stable code, retryability, stage, and sanitized details |
| Licenses | SPDX identifiers where a dataset or publication carries a license |

## 7. Operational and Audit Requirements

The governance layer must answer, without joining component log files manually:

1. What definition, code version, parameters, identity, and environment ran?
2. Which source window and schema were read?
3. Which exact files crossed the trust boundary, and were they verified?
4. Which raw and curated table snapshots became visible?
5. Which quality and policy checks ran, failed, warned, or were overridden?
6. Who approved, cancelled, retried, replayed, or changed the operation?
7. Which downstream datasets and columns are affected by a change?
8. Can the run be replayed from immutable inputs and pinned definitions?
9. Is each required DR copy current, verified, and restorable within policy?
10. For OCDS data, which releases and records were published, under which
    schema, extensions, mapping, license, and publication policy?

Required operational projections are workflow, component run, dataset,
artifact/evidence, lineage/impact, policy/approval, OCDS publication, and DR
readiness views.

## 8. Retention and Integrity

- PostgreSQL holds searchable control-plane projections, not bulk manifests.
- Kafka is transport and replay buffer, not the permanent audit archive.
- Native manifests, policy reports, and publication packages live in versioned
  object storage.
- Audit and critical evidence are periodically sealed into WORM storage.
- Retention is policy-driven by tenant, dataset classification, evidence type,
  and legal hold.
- Hash-chain or signed-batch sealing makes deletion or modification detectable.
- Every purge produces an audit record and must preserve material referenced by
  an active legal hold, published OCDS record, or reproducibility policy.

## 9. Standardization and Code Removal Method

No runtime code is removed during the requirements phase. The migration phase
uses this sequence:

1. Inventory every manifest, run model, error type, identifier, timestamp,
   schema fingerprint, audit store, lineage model, and retention worker.
2. Classify each as component-native evidence, shared governance concern, or
   obsolete/duplicate behavior.
3. Select one owner and canonical contract for each shared concern.
4. Build adapters from existing native outputs to the canonical model.
5. Add contract and conformance tests across language boundaries.
6. Dual-publish old and new forms and compare projections in a shadow period.
7. Migrate all consumers and publish a deprecation deadline.
8. Remove old code only after usage telemetry is zero, rollback evidence exists,
   and the owning repositories pass the end-to-end reference workflow.

Likely consolidation candidates, subject to inventory evidence, are duplicated
run summaries, generic artifact strings, error taxonomies, timestamp helpers,
schema-fingerprint algorithms, operator audit envelopes, and lineage IDs.

Native extraction, transfer, Iceberg commit, Spark execution, mainframe decode,
and DR recovery manifests are not candidates for replacement. They are evidence
sources with domain details the shared envelope intentionally does not copy.

## 10. Delivery Phases

### Phase 0: Decisions

- Approve this ownership model and vocabulary.
- Register the OCDS publisher prefix if XogtaTech or a customer will publish.
- Choose the first OCDS source system and complete field/codelist mappings with
  procurement, source-data, and OCDS specialists.
- Pin common standard versions and write ADRs for event, lineage, and audit
  integrity profiles.

### Phase 1: Shared contracts

- Add versioned `DatasetRef`, `DatasetVersionRef`, `ArtifactRef`, `EvidenceRef`,
  `PolicyResult`, `LineageRef`, and common error schemas to Artio Orchestra.
- Extend Artio Orchestra outcomes with typed consumed/produced datasets and artifacts.
- Add governance evidence and audit event families with compatibility gates.

### Phase 2: Adapters and evidence store

- Adapt gomainframe/copyparq, pullparq, cloudcopy, pushparq, etl-engine, and Artio
  DR native outputs.
- Add immutable evidence storage, searchable PostgreSQL projections, and WORM
  sealing.
- Preserve pull/cloudcopy/push trust-zone identity separation.

### Phase 3: Policy and lineage

- Add admission, dispatch, transfer, commit, and post-run policy evaluation.
- Ingest OpenLineage and component-native lineage into dataset-version and
  column-level projections.
- Add approvals, overrides, impact analysis, and policy evidence.

### Phase 4: OCDS profile

- Implement mapping/codelist registries and OCDS package validation.
- Generate immutable releases and reproducible records.
- Publish JSON, bulk files, API access, and derived tabular forms.
- Record publication and amendment evidence in Artio Orchestra.

### Phase 5: Consolidation

- Run the inventory and ownership matrix.
- Dual-publish and compare canonical contracts.
- Deprecate and remove duplicate shared code repository by repository.

## 11. Reference Acceptance Workflow

The first platform acceptance test is one correlated flow:

```text
mainframe/DB2 source
  -> gomainframe/copyparq decode
  -> pullparq extraction manifest
  -> cloudcopy transfer manifest
  -> pushparq raw Iceberg snapshot
  -> etl-engine curated snapshot
  -> OCDS release and record publication, when the dataset uses the OCDS profile
```

The test passes only when:

- every step runs under a distinct, least-privilege Artio Orchestra environment identity;
- all steps share one Artio Orchestra correlation and trace chain;
- every artifact verifies its predecessor before use;
- schema, quality, policy, lineage, and audit evidence are queryable in Artio Orchestra;
- cancellation, retry, resume, and replay preserve idempotency;
- the raw and curated snapshots link to exact component and definition versions;
- an OCDS publication validates against its pinned schema and extensions, and
  its records can be reproduced from retained releases;
- one downloadable evidence report answers the ten operational questions in
  section 7.

## 12. Explicit Non-Goals

- Replacing component-native manifests with one lowest-common-denominator file.
- Moving data through the Artio Orchestra Master or Kafka.
- Giving one service identity source-read, transfer, and catalog-write access.
- Treating job dependencies as complete data lineage.
- Making every dataset OCDS-shaped.
- Implementing procurement business semantics without an approved field and
  codelist mapping.
- Removing code before contract adapters and shadow comparisons prove the
  replacement.

## 13. Artio Orchestra Readiness Baseline

The first Artio Orchestra-only implementation phase is complete. It provides:

- versioned Avro contracts and frozen Python models for datasets, dataset
  versions, artifact references, evidence events, and OCDS publication profiles;
- project- and tenant-scoped SQLite and PostgreSQL projections;
- immutable dataset versions, artifacts, and evidence IDs with idempotent replay;
- optimistic versioning for dataset metadata and OCDS profiles;
- project-authorized, operator-audited Master APIs;
- evidence admission checks for referenced artifacts and dataset versions;
- OCDS profile admission checks for the `ocds` dataset declaration and immutable
  field/codelist mapping artifacts;
- FULL_TRANSITIVE schema-registry subjects;
- shared Avro codec support and a tenant/project-scoped governance evidence
  Kafka topic name.

This baseline makes Artio Orchestra ready to own governance contracts before other
components are changed. It does not yet make the complete governance plane
production-ready. The following remain Artio Orchestra work and must precede broad
component adoption:

| Capability | State after baseline | Required next closure |
| --- | --- | --- |
| Evidence transport | Contract, codec, and topic defined | Kafka consumer, retry/dead-letter, idempotent projection, ACLs |
| Policy | Requirements only | Versioned policy/decision contracts, evaluator port, admission hooks, overrides |
| Lineage | Dataset-version IDs present in evidence | OpenLineage ingestion, edge store, column facets, impact API |
| Audit integrity | Existing operator audit covers API mutations | Rich resource actions, before/after digests, WORM batch sealing |
| Retention | Dataset policy captured | Evidence/artifact retention worker, legal-hold enforcement, purge evidence |
| OCDS | Versioned profile and mapping evidence enforced | Package validation, merge conformance, publication approval and evidence |
| Operations | Read APIs available | Governance dashboards, evidence export, SLA and DR readiness views |
| PostgreSQL | Schema and adapter wired | Execute integration suite against a dedicated database supplied through `ARTIO_ORCHESTRA_TEST_POSTGRES_DSN` |

PostgreSQL integration tests consume `ARTIO_ORCHESTRA_TEST_POSTGRES_DSN`. Local validation
uses a disposable PostgreSQL 17 Docker container on a dynamic localhost port;
CI can supply its PostgreSQL service through the same DSN interface. The DSN
must identify a dedicated disposable test database because integration fixtures
run migrations and truncate Artio Orchestra-owned tables between tests. Credentials
belong in the environment's secret facility and must never be committed or
logged.

External adapters must not begin until the evidence consumer, policy decision
contract, and PostgreSQL integration test are closed. Those controls prevent
components from dual-publishing into an incomplete governance path.