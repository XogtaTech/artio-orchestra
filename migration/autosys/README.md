# migration/autosys - JIL importer

The importer converts AutoSys command-job JIL into native `JobDefinition` and
`ScheduledJob` models. Deployment-specific values such as project, image,
target environment, runtime identity, and time zone are supplied once through
`AutoSysImportContext`.

```python
from artio_orchestra_migration.autosys import AutoSysImportContext, import_jil

results = import_jil(jil_document, AutoSysImportContext(...))
```

Current mappings:

- `command` -> local-pod shell launch
- `start_times`, `days_of_week`, and `run_calendar` -> T1 time trigger
- flat `condition: s()/d()/f()` expressions -> typed T3 dependencies
- `s()/d()/f(job, HH.MM)` -> dependency lookback in hours and minutes
- `exitcode(job) = N` -> terminal dependency with an allowed exit code
- `watch_file` and `watch_file_min_size` -> local T2 file trigger
- `box_name` -> group, `n_retrys` above 0 -> `recovery_policy.restart`, which retries once; the
  job's `warnings` say so
- `term_run_time` minutes -> runtime timeout seconds
- `alarm_if_fail: 1` -> failure notification when `alarm_channel` is supplied
- `date_conditions: 0` -> no T1 trigger without disabling the job

Jobs without a trigger are returned with `schedule=None` for manual or API
authoring. Unsupported job types, mixed nested dependency logic, implicit
dependency operators, non-equality exit-code comparisons, incomplete calendar
schedules, termination alarms, and runtime-duration alarms fail explicitly.

Refs: artio-orchestra-scheduler-mapping section Autosys.
