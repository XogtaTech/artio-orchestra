# master — on-prem control plane (the trusted hub)

The Master lives **on-prem**, inside the security perimeter. It is the authoring
surface, the global scheduler, the dispatcher, and the root of the ② delegation
chain. It talks to Children only over Kafka.

Subpackages: `api`, `scheduler`, `dispatcher`, `registry`, `outcome_consumer`,
`airflow`.

Refs: artio-orchestra-kubernetes-deployment § Topology.

## SQLite schema lifecycle

The local/reference control plane records independent schema versions for the
registry, schedules, dispatch ledger, scheduler state, run requests, and audit
components in `artio_orchestra_schema_versions`. Business calendars use the same lifecycle. Component
migrations run under `BEGIN IMMEDIATE`, are
ordered and transactional, and are safe to rerun when several stores share the
same database file. Startup rejects missing required columns and database
versions newer than the running binary instead of failing later during work.

Version 1 validates the existing table bootstrap. Future schema changes must be
added as the next contiguous `SQLiteMigration` for the owning component; never
edit an already released migration.

## Master storage selection

`ARTIO_ORCHESTRA_STATE_DATABASE` is the authoritative SQLite path for process-owned
Master stores. The default `ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND=sqlite` keeps the
registry and process-owned stores together. The compatibility mode
`ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND=split` plus `ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN` places
only the environment/job registry in PostgreSQL; schedules, state, outboxes,
actions, audit, calendars, notifications, run requests, and heartbeats remain
on the state database. `ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND=postgres` places every
Master-owned store, including scheduler leadership and consumer retry state, in
PostgreSQL. Existing SQLite installations must complete the verified transfer
runbook before selecting it.

The idempotent schema catalog can be applied before store cutover with:

```python
from artio_orchestra_master import migrate_postgres

migrate_postgres("postgresql://user:password@postgres.example/artio-orchestra")
```

It creates the registry, schedule, scheduler state, ledger, outbox, action,
audit, calendar, notification, run-request, heartbeat, retention, and leader
lease tables and records component versions in `artio_orchestra_schema_versions`. All
process-owned stores have PostgreSQL adapters. Use the
[SQLite to PostgreSQL transfer runbook](../docs/sqlite-to-postgres.md) before
selecting `ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND=postgres` for existing state.

## Business calendars

Business calendars are durable, project-owned records with globally unique IDs
for deterministic scheduler resolution. Master exposes audited create, list,
read, and optimistic update APIs. Schedule mutations validate all primary,
include, and exclude calendar references against project ownership; scheduler
startup hydrates the calendar registry from the shared control-plane database.

Schedule definitions can be removed with an expected version. A stale version
returns a conflict and an unknown or already removed schedule returns not found.
Removal stops future scheduler evaluation without deleting runs, dispatches,
outcomes, or immutable audit history.

Job definitions support optimistic activation changes through their existing
versioned update endpoint. Disabling a job preserves its launch definition,
schedule, outcomes, and audit history while preventing new scheduler dispatch.

## Scheduler ownership

The scheduler acquires a durable `scheduler` leader lease before each
evaluation cycle. The owner ID is pod-unique in Helm deployments, lease expiry
allows a replacement scheduler to take over, and dispatch-level claims remain
the final duplicate-prevention boundary. This protects shared database
deployments. The chart
allows multiple rolling control replicas only with `storageBackend=postgres`;
SQLite and split modes remain fixed to one `Recreate` replica.

## Schedule dependencies

Same-project job dependencies are resolved against the registry when schedules
are created or updated. Missing predecessors and direct self-dependencies are
rejected before persistence. Named signals and explicitly scoped cross-project
dependencies remain supported by the scheduler without assuming registry
visibility across project authorization boundaries.

Schedule guard windows are timezone-aware and ordered: earliest start cannot be
after latest start, and both start guards must precede the completion deadline.
Master enforces these invariants for every API and persisted-store caller.

## Post-run actions

The outcome consumer executes post-run actions only after durable outcome state
is written and before Kafka acknowledgement. Action claims are persisted by
project, correlation ID, and action position, making redelivery idempotent;
handler failures release the claim so Kafka retry can execute them again.
Success/failure derive from outcome status, while late and SLA-breach events use
actual run timestamps against schedule guards. `SET_SIGNAL` is the first concrete
handler. `RERUN` dispatches one fresh work item through the standard Dispatcher
with deterministic message and correlation IDs across outcome redelivery; rerun
outcomes cannot recursively rerun. `FORCE_DOWNSTREAM` creates one deterministic
run request for an existing same-project target, allowing the scheduler to apply
activation, concurrency, and resource guards before dispatch. Notify remains an
explicit handler port rather than a hidden no-op. `NOTIFY` persists one
deterministic, transport-neutral outbox record with its channel, subject, and
message. Outcome redelivery cannot duplicate the record; a separate delivery
worker owns external transport and delivery-status updates.

Run that worker as `python -m artio_orchestra_master notification-delivery`. It reads the
shared `ARTIO_ORCHESTRA_STATE_DATABASE` and resolves action-authored channel names through
the deployment-owned `ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS` JSON object. Poll interval,
retry delay, lease duration, batch size, and HTTP timeout are configurable with
the `ARTIO_ORCHESTRA_NOTIFICATION_*` environment variables defined by
`NotificationDeliverySettings`.

Workers atomically lease records before network I/O, recover expired claims,
and persist attempt count, next availability, and the latest error. Delivery is
at least once across a process crash after an endpoint accepts a request but
before `SENT` is committed; webhook receivers must deduplicate by the stable
`notification_id` included in every JSON payload.

## Manual runs

The API persists audited, idempotent run-now requests without owning Kafka
credentials. The scheduler claims those requests and dispatches canonical work
through its existing Dispatcher. Manual runs bypass time, event, and dependency
readiness, but require an enabled scheduled job and still honor max concurrency
and atomic global-resource reservations. Kafka failures release the claim for a
retry with deterministic message and correlation IDs.
Pending requests can be cancelled with an atomic state transition. Cancellation
cannot succeed after scheduler claim or dispatch, so an operator never receives
a false assurance that already-owned work was stopped.

## Global resources

Project resource capacities are discoverable as a collection and report both
configured and currently available units. Availability is calculated against
active atomic reservations. Audited capacity updates cannot reduce capacity
below current use, and project authorization isolates reads and writes.

## Scheduler events

Active durable event occurrences are queryable per project until a successful
scheduler cycle consumes the oldest occurrence for their event key. Later queued
occurrences remain active for subsequent cycles. Publication accepts
caller-provided occurrence IDs for idempotent producer retries or generates one
when omitted. Consumed occurrences remain durable state but leave the active
collection.
