# master/scheduler — GLOBAL trigger evaluation

Evaluates the conditions that can only be judged centrally, then decides *when*
to dispatch.

## Evaluates
- **T1** time/calendar (via libs/artio_orchestra_calendar)
- **T3** cross-project job dependencies
- **T4** bus/variable events
- **T5** global resource pools
- Guards: earliest/latest window, must-complete-by SLA, misfire/catchup.

## What to build here
- The evaluation loop; on satisfied → hand off to `dispatcher`.
- Local conditions (file-watch, local resources) are NOT here — they run on the
  agent (`agent/local_triggers`).

Refs: artio-orchestra-scheduling-model § Master vs Child evaluation.

## Implemented evaluator

`artio_orchestra_master.scheduler.MasterScheduler` deterministically evaluates:

- Cron/run-time schedules in IANA time zones plus named business calendars.
- Cross-project job outcomes, named signals, exit-code predicates, and lookbacks.
- Named events, global resource amounts, and per-job concurrency limits.
- Earliest/latest start and completion-deadline guards.

When ready, it builds the typed `WorkDispatch` and hands it to the existing
dispatcher. File-watch details are copied into `TriggerContext` but never checked
by the Master.

`artio_orchestra_master.scheduler_loop` provides durable, lease-recovered slot claims
around that evaluator. Scheduled message and correlation IDs are deterministic.
The production scheduler resolves each dispatch into an idempotent PostgreSQL outbox,
then a leased publisher records synchronous Kafka broker delivery. A crash after
broker acceptance but before marking the outbox sent may redeliver the same
message ID, preserving an explicit at-least-once contract for the Agent to
deduplicate durably.
`PostgresScheduleStore` is the durable schedule source. It persists
trigger, dependency, event, resource, local-condition, action, guard, and misfire
configuration while resolving the current Job Definition from the registry on
every read. Resource reservation and misfire history remain subsequent
scheduler work.

`artio_orchestra_master.scheduler_partitions` splits scheduling between
scheduler replicas by Agent. Each Agent is a scheduling unit unless an
administrator groups several (`/projects/{project_id}/agent-groups`); Agents
serving one environment are always one unit; a job with no known environment
goes to the fallback unit. Each replica holds per-unit leases, renewed in one
statement per pass, takes its fair share of the units, and evaluates only
their jobs and run requests. Retention runs under the `scheduler:coordinator`
lease. One replica holds every unit, as a single scheduler did.

`PostgresSchedulerStateStore` persists idempotent, project-scoped event occurrences.
The API accepts occurrences with caller-provided IDs, and the scheduler consumes
active occurrences only after successful dispatch so events survive process and
Kafka failures without firing once per polling interval.

The same store manages project-scoped global resource pools. Capacity is claimed
atomically before dispatch, the reservation is bound to the published dispatch
message ID, publication failure restores capacity, and the correlated terminal
outcome releases it. The API exposes authorized capacity read/update operations.

Per-job evaluation cursors persist misfire history. On first observation no
historical runs are invented. `SKIP` considers only the current minute,
`RUN_ONCE` chooses the latest missed due slot, and `CATCH_UP` drains oldest due
slots in bounded batches. Catch-up batch size and lookback minutes are validated
process settings and Helm values; publication failures do not advance the cursor.
