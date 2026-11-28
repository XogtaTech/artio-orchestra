# master/outcome_consumer — consume ④ + progress

Consumes results and progress events from Kafka and updates platform state.

## What to build here
- Consume `outcome.final` + `outcome.progress`; correlate via `correlation_id`.
- Update run state, durations, SLA status.
- Fan out `downstream_signals` so dependent jobs (T3) can proceed.
- Feed the read models behind `master/api` dashboards.

The consumer application also polls the dedicated Child heartbeat topic. It
validates the project partition key and upserts the newest report into the shared
SQLite state database for the read-only Master API. Heartbeats never travel over
the UI API from Child to Master.

Depends on: libs/artio_orchestra_kafka, registry.
