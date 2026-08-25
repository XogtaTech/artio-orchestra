# ui — ⑤ scheduling UI

Clean, fluid, **Palate-matching** front end for defining jobs, calendars,
triggers, environments, and viewing runs. Generated from the standard schema.

## What to build here
- TypeScript/React app; a **single design-token file** carrying the Palate tokens
  (grays, `#2F6FED` accent, green/amber/red semantics, 11px uppercase labels,
  8px radii, flat/hairline depth).
- Everything binds to standard fields; `extra_attributes` shown as read-only JSON.

Refs: raaga-ui-design-language.

## Implemented application

The Vite/React/TypeScript application provides responsive light and dark modes,
project and operator context, overview metrics, job definitions, target
environment cards, schedule state, persisted run history, and immutable audit
activity. The browser title tracks the active view, and the desktop brand returns
operators to Overview while retaining the main-content fragment target. All
visual values are centralized in `src/styles/tokens.css`; status is conveyed with
text and symbols rather than filled chips. Loading, API failure, empty, keyboard,
and reduced-motion states are explicit.

The typed client uses `VITE_RAAGA_API_URL` (default `/api`) and sends
`X-Raaga-Project-ID` plus `X-Raaga-Operator-ID`. During local development Vite
proxies `/api` to `http://localhost:8080`.

```bash
npm install
npm run dev
npm run build
npm test
```

Run status and duration come only from the Master's persisted run-list API; the
UI never synthesizes execution state from job or schedule definitions.

The Airflow page groups persisted schedules by `child_airflow_ref` and shows the
real Master-to-Kafka-to-Child execution route, generic DAG configuration,
assigned jobs, runtimes, target environments, and serving agents. It links to a
registered `airflow` or `webserver` environment endpoint when present. The page
uses the Master's Kafka-backed health summary and shows reported Airflow/DAG
versions, executor, triggerer state, agent, and last report time. Master owns the
deployment-configured freshness window; stale and never-reported routed Children
remain explicit rather than being inferred from registry metadata in the browser.
Environment authoring accepts that optional Airflow UI URL as endpoint metadata;
it is never used for Master-to-Child execution traffic, which remains Kafka-only.

The Environments page includes the first authoring workflow. It creates typed
target environments, parses one-to-many serving agent bindings, sends explicit
operator/project/request headers for audit, and refreshes registry state only
after a successful mutation. Runtime identity values remain opaque references.

The Jobs page authors both local-pod and managed-service launch shapes. Local
Python, JAR, shell, Spark, SQL, and container jobs select Kubernetes targets and
submit image and command fields. Databricks, Lambda, Dataflow, Cloud Functions,
EMR, Dataproc, Glue, Azure Synapse, and synchronous HTTP-triggered Azure
Functions jobs select cloud-project targets and show the provider fields
required by the agent's Airflow contract. JSON-shaped provider values remain
strings in `target_ref` for authoritative adapter validation. Retries, timeout,
priority, and an empty extension tail use the standard typed fields for both
execution modes.

Unscheduled jobs can receive a time trigger from the Jobs page. The workflow
requires tenant and child-Airflow routing, an IANA time zone, cron expression,
execution environment, and an explicit `SKIP`, `RUN_ONCE`, or `CATCH_UP`
misfire policy. Jobs with an existing schedule are excluded from the selector.
The same form can progressively switch to a durable event key and can attach an
optional project resource name/amount guard; absent guards are not serialized.
Existing schedules expose a two-step remove command. It sends the displayed
schedule version for optimistic concurrency, refreshes after success, and does
not imply deletion of run or audit history.
Enabled jobs expose a two-step disable command; disabled jobs can be enabled
directly. Both operations submit the complete current definition and displayed
version so concurrent edits fail instead of losing launch configuration.
Enabled scheduled jobs also expose Run now. The command queues one audited,
idempotent request and changes to a non-repeatable queued state after the API
accepts it; unscheduled and disabled jobs do not expose the command.
The Runs page lists those durable requests separately from execution history,
including operator, acceptance time, queue state, and dispatch correlation.
Pending rows expose a two-step cancellation command. Cancelled rows remain
visible as durable control history; claimed or dispatched rows cannot be cancelled.

The Calendars page reads durable project calendar state and authors working
weekdays, IANA time zone, ISO holiday dates, and additional-business-day
overrides. Calendar mutations carry the same operator/project/request audit
headers as all other authoring flows and refresh only after successful writes.
Time schedules can select one of those persisted calendars and optionally apply
a positive or negative nth-business-day position (`-1` means the last business
day). Zero and positions without a selected calendar are rejected in the form.
Schedule authoring can also attach a same-project upstream job with explicit
success, failure, done, or started semantics, optional integer exit-code filters,
and a non-negative lookback window. The target job is excluded from predecessor
choices; Master performs the authoritative existence and self-cycle checks.
Optional local-time earliest/latest start and completion-deadline fields are
serialized as timezone-aware ISO timestamps. The form checks ordering for fast
feedback while Master remains authoritative.
Schedules may add one post-run set-signal or bounded rerun action for success,
failure, late, or SLA-breach events. Master validates signal names; reruns
default to failure and execute once without recursion. Both execute
idempotently after durable outcome persistence.
Force-downstream is also available and selects another same-project job. The
source job is excluded, and Master authoritatively validates the target before
the action is persisted.
Notify is available with a required transport-neutral channel. The Notifications
page lists durable outbox records, pending/claimed/sent state, attempt count, and
latest transport error; it does not represent a pending record as externally
delivered.
The Resources page lists project capacity, reservations, availability, and
utilization, and provides an audited create/update form. These names are the
same resource guards available in schedule authoring.
The Events page publishes audited project events and lists pending durable
occurrences. Operators may supply a stable occurrence ID for idempotency; the
active queue refreshes after writes, and the oldest occurrence disappears after
each successful matching scheduler cycle.
