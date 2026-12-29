# ui — ⑤ scheduling UI

Operational front end for defining jobs, calendars, triggers, environments,
and investigating runs. Uses the standard API schema and retains Artio Orchestra branding.

## Visual direction
- TypeScript/React app with centralized light/dark design tokens: cool-neutral
  `#f6f8fb` canvas, white surfaces, restrained blue, readable dense typography,
  higher-contrast semantic colors and explicit keyboard focus.
- Everything binds to standard fields; no fabricated health or SLA metrics.

Refs: artio-orchestra-ui-design-language.

## Implemented application

The Vite/React/TypeScript application provides responsive light and dark modes,
project and operator context, overview metrics, job definitions, target
environment cards, schedule state, persisted run history, and immutable audit
activity. The browser title tracks the active view, and the desktop brand returns
operators to Overview while retaining the main-content fragment target. All
visual values are centralized in `src/styles/tokens.css`; status is conveyed with
text and symbols rather than filled chips. Loading, API failure, empty, keyboard,
and reduced-motion states are explicit.

### Operational workspace

- All eleven pages are grouped under Workspace, Operations and Platform.
  On mobile, a labelled Menu disclosure replaces the compressed icon bar;
  project Apply, operator, theme, refresh and navigation search remain visible.
- Cmd/Ctrl+K opens a searchable navigation dialog. Search by page or group,
  use arrow keys/Enter to navigate, Tab/Shift+Tab within the dialog and Escape
  to close. Background content is inert and focus returns to the invoker.
  A skip link targets the focusable main landmark.
- Theme follows the system setting only: dark when `(prefers-color-scheme: dark)`
  matches, otherwise light. Light is the default when there is no preference,
  media-query support is unavailable, or `matchMedia` throws. System changes
  update the theme immediately; the accessible, noninteractive “System theme:
  dark/light” indicator replaces the manual toggle. Modern and legacy media-query
  listeners are cleaned up on unmount. Old `artio-orchestra.theme` values are ignored;
  there are no theme storage reads or writes. Project/operator context, API data,
  form contents and credentials are never persisted by the UI.
- Control-plane status reflects complete dashboard requests: checking while
  fetching, connected after success, unavailable with no snapshot, or stale
  after failure with a prior snapshot / 45 seconds without a successful update.
  Last-updated time is the browser receipt time, not an upstream freshness SLA.
  Stale snapshots remain visible with a warning; provider error bodies are not
  copied into dashboard status. A complete snapshot requires all eleven reads.
- Polling runs every 15 seconds, skips overlapping background loads and makes
  no requests while the document is hidden. Returning to the tab refreshes it.
  Responses, failures and loading state are guarded by generation and context;
  changing project or operator immediately removes the old snapshot and forms.
  A manual refresh can supersede a stalled request; network requests already
  issued are not aborted, but their superseded results are ignored.
- Needs attention links to failed outcomes, pending dispatch requests and
  unreported Child Airflows using API data. Counts describe the loaded window
  (up to 200 runs / 50 requests), not a global backlog or incident/SLA score.
- Jobs search matches job ID, name, runtime and environment ID/display name.
  Runs combine status, job and text filters across history and manual requests.
  Result counts, no-match states and clear actions distinguish filtering from
  empty API data. Filters survive refreshes; mutation eligibility and two-step
  cancellation/disable/remove policies are retained.

### Verification

`npm test` runs the existing Vitest suite including operational component tests
for keyboard access, system-theme startup/fallbacks, ignored saved themes,
live theme changes and listener cleanup, counts/filters, API failures/recovery,
superseded requests, context isolation and hidden-tab polling. `npm run build`
checks TypeScript and produces production assets. Browser smoke checks at 390px
cover all eleven routes, visible project/operator controls and document overflow;
desktop checks cover command navigation and focus restoration. These checks use
intercepted fixture responses and do not qualify a deployed Master or cloud runtime.

The console opens the project in its address, `?project=<id>`. Without one it opens
the deployment's: `master.api.console.project` in the Helm chart,
`ARTIO_ORCHESTRA_CONSOLE_PROJECT` for the Master, `VITE_ARTIO_ORCHESTRA_PROJECT` for
`npm run dev`. With neither it asks and requests nothing. Apply puts the project into the
address, so a reload or a link opens the same one.

The typed client uses `VITE_ARTIO_ORCHESTRA_API_URL` (default `/api`) and sends
`X-Artio-Orchestra-Project-ID` plus `X-Artio-Orchestra-Operator-ID`. During local development Vite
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
