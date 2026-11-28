# schemas/work_dispatch — ③ work.dispatch (Master → Child)

The payload the Master produces to a Child's work topic when a trigger fires.

## Composition (all typed standard fields + tail)
- **Child project details:** `project_id`, `child_airflow_ref`, `environment`.
- **Job-needed details:** `job_id`, `job_type`, `priority`, `dependencies`,
  `timeout`, `retries`.
- **Launch-spec** (see artio-orchestra-runtime-launch): `runtime_type`,
  `target_environment_ref`, `execution_mode`, `image`, `entrypoint`/`command`,
  `args`, `env`, `resources`, `artifact_ref`, `target_ref`, `runtime_identity_ref`.
- **Trigger** (see artio-orchestra-scheduling-model): the resolved schedule/trigger context.
- **Schedule behavior:** post-run `actions`, `group_id`, start/deadline guards,
  and `misfire_policy`. Earliest and latest start must precede
  `must_complete_by`; invalid combinations are rejected when constructing or
    decoding a dispatch. Standard action parameters are validated at the same
    boundary: `SET_SIGNAL` requires `signal`, `NOTIFY` requires `channel`, and
    `FORCE_DOWNSTREAM` requires `job_id`; `RERUN` requires none.
- `extra_attributes` — opaque, forwarded to the job unmodified.

Refs: artio-orchestra-message-contract § ③, artio-orchestra-runtime-launch, artio-orchestra-scheduling-model.
