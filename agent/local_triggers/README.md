# agent/local_triggers — LOCAL condition evaluation

Conditions the on-prem Master cannot see and must be judged on the agent.

## What to build here
- **T2 file-watch:** watch_path/pattern, arrival|modify|delete, min_size,
  stable_for settle, timeout — evaluated where the file actually lives.
- Local resource/concurrency limits.
- Master dispatches a "watch-then-run" spec; this module does the wait, then the
  generic DAG runs.

Refs: artio-orchestra-scheduling-model § Master vs Child evaluation (T2 is local).

## Implemented evaluator

`LocalConditionEvaluator` handles arrival, modify, and delete watches using file
patterns, minimum size, stable-for windows, and timeout tracking. Evaluation is
stateful and deterministic; the work consumer leaves the Kafka record
unacknowledged until the condition is ready.

`LocalResourceManager` provides concurrency-safe amount-based leases for pools
configured on an agent. Leases are acquired before driver execution and released
in a `finally` path. Pools not configured locally remain available for global or
Airflow-level management.
