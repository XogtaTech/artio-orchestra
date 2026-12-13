# master/api — UI backend / REST API

Serves the ⑤ UI and external automation.

## Platform health

`GET /health/live` reports only that the API process can serve requests.
`GET /health/ready` runs side-effect-free reads against every API persistence
domain and returns `503` with failed dependency names when the control plane
cannot safely accept traffic. Neither endpoint requires project headers.

## What to build here
- CRUD for job definitions, Target Environments, calendars, resource pools,
  delegation grants (persisted in `master/registry`).
- Read APIs for run state / dashboards (fed by `outcome_consumer`).
- AuthN/Z for operators; audit logging.
- Binds to the standard schema — field names map 1:1 to the UI's tiny labels.

## Child Airflow health

`GET /projects/{project_id}/child-airflows/health` joins distinct Child routing
references from persisted schedules with the latest Kafka heartbeat projection.
It returns authoritative Healthy, Stale, and Unreported counts plus per-Child
deployment facts. `ARTIO_ORCHESTRA_HEARTBEAT_STALE_SECONDS` configures freshness at Master
startup; clients do not recompute status from wall-clock time.

The raw `/child-airflows/heartbeats` collection remains available for diagnostic
consumers and does not include routed Children that have never reported.

Depends on: registry, libs/artio_orchestra_core. Serves: ui.

## Implemented

`artio_orchestra_master.api` provides project-scoped Target Environment create, list,
read, and optimistic-versioned update endpoints. It also provides Job Definition
create, list, read, and optimistic-versioned update endpoints backed by registry
dependency and cycle validation, plus delegation grant/revoke endpoints. Opaque
job attributes cross HTTP only as base64 and are never interpreted. In JWT mode,
the token project claim is checked against the URL before registry access.
Header project scope is used only by the explicit local-development adapter.

Schedule create, list, read, and optimistic-versioned update endpoints persist
trigger and guard configuration against the path's current Job Definition. The
durable scheduler process reads the same store and resolves updated job fields at
evaluation time.
Force-downstream actions require an existing same-project target and cannot
target their source job; invalid action graphs are rejected before persistence.
Notify actions require a non-empty channel. Project-scoped notification reads
expose the durable outbox and its delivery status without treating acceptance
into the outbox as external delivery. Reads include pending, claimed, and sent
state plus attempt count, retry availability, claim time, and latest error.

Enabled scheduled jobs accept audited run-now requests. The API stores the
request using `X-Request-ID` as its idempotency key and returns `202`; the
scheduler process owns Kafka publication and retries. Unscheduled or unknown
jobs return not found, and disabled jobs return conflict.
Project-scoped request status reads expose pending, claimed, dispatched,
cancelled, and rejected control commands with dispatch correlation metadata when available.
These records remain distinct from Agent-reported run outcomes.
Audited cancellation is allowed only while a request is pending; scheduler-owned
or terminal requests return conflict and cross-project identifiers return not found.

Active non-terminal runs accept `POST /projects/{project_id}/runs/{run_id}/cancel`.
The API resolves the original dispatch from durable run state, derives the owning
Agent from that persisted work instead of caller input, and queues a typed command
on the project's control topic through the dispatch outbox. `X-Request-ID` makes
retries idempotent. Unknown runs or dispatches return not found, terminal runs
return conflict, and cross-project access is rejected.

Project-scoped event ingestion accepts optional caller occurrence IDs for
idempotency. Events persist in scheduler state until at least one matching
schedule dispatches successfully. Each successful cycle consumes only the oldest
occurrence for that event key; reusing an occurrence ID for another event key is
rejected.

Project-scoped resource endpoints configure and report scheduler pool capacity.
Capacity cannot be reduced below active reservations, and identically named pools
in different projects remain isolated.

Production deployments use `Authorization: Bearer <JWT>` and validate the
signature, subject, expiry, issuer, audience, project claims, and write role
before serving the API. Every mutating HTTP request is recorded with request ID,
project scope, method, path, response status, and UTC time. Bodies are never
audited, preventing credentials or opaque extension data from entering the audit
log. Rejected mutations are retained, and audit reads are project-scoped.
`ARTIO_ORCHESTRA_AUTH_MODE=header` remains an explicit local-development adapter for the
existing UI and tests; it must not be used for a production Service. It accepts
the identity headers only from peers listed in `ARTIO_ORCHESTRA_TRUSTED_PROXIES`
and does not start without that list (see docs/AUTHENTICATION.md). JWT mode
uses a configured HMAC verification secret and is intended to sit behind an OIDC
issuer or token broker until asymmetric JWKS and mTLS principal verification are
added.

Outcome progress and terminal messages are deduplicated into durable run records.
Project run lists, job-specific run history, and run detail APIs expose standard
status, timing, exit code, metrics, outputs, artifacts, datasets, and downstream
signals without interpreting opaque extension data.

The ASGI application is available as `artio_orchestra_master.api:app`. It is built
when the server first reads that attribute, and requires `ARTIO_ORCHESTRA_POSTGRES_DSN`:
every API replica reads and writes the same PostgreSQL database.
