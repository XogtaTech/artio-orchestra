# agent/reporter — produce ④ + progress

Reports execution state back to the Master over Kafka.

## What to build here
- Produce `outcome.progress` during the run (real-time stream).
- Produce `outcome.final` with status/outputs/downstream_signals on completion.
- Map driver `fetch_result()` → the ④ schema; carry `correlation_id`.

Depends on: libs/artio_orchestra_kafka, schemas/outcome.
