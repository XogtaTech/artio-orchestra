# agent/drivers — runtime-driver interface

The uniform contract every `runtime_type` implements (thin wrapper over the
matching Airflow provider operator).

## Interface
`submit(launch_spec, target_env, identity)` · `poll_status()` · `fetch_result()`
→ ④ · `cancel()`.

The current local synchronous boundary is
`RuntimeDriver.execute(ExecutionPlan) -> DriverResult`. The driver registry maps
runtime types to implementations; remote drivers will extend this with the
submit/poll/fetch/cancel lifecycle and deferrable Airflow operators.

## What to build here
- The base driver + registry keyed by `runtime_type`.
- Async/deferrable support (Airflow triggerer) for long remote runs.

Subfolders: `local/`, `remote/`. Refs: artio-orchestra-runtime-launch § driver abstraction.
