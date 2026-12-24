# migration/tidal - Tidal importer

The importer converts a normalized JSON interchange exported from Tidal into
native `JobDefinition` and `ScheduledJob` models. Source-specific extraction
should produce top-level `jobs` and/or `groups[{name,jobs}]`. Deployment-specific
agents and agent lists are bound to Artio Orchestra target environments, images, and
runtime identities through `TidalImportContext`.

```python
from artio_orchestra_migration.tidal import TidalImportContext, import_tidal_json

results = import_tidal_json(export_document, TidalImportContext(...))
```

Current mappings:

- command jobs -> local-pod shell launches
- groups -> schedule groups
- agents and agent lists -> caller-supplied target environment bindings
- calendar run times, weekdays, months, and calendar IDs -> T1
- time dependency timestamps -> earliest/latest/deadline guards
- job dependencies -> typed T3 dependencies with all/any logic
- one file dependency -> local T2 details
- one variable or event dependency -> T4 event trigger
- output events -> success `SET_SIGNAL` actions
- notify, rerun, and set-signal actions -> standard actions
- timeout and enabled state -> standard job fields; retries above 0 ->
  `recovery_policy.restart`, which retries once; the job's `warnings` say so

Jobs without triggers return `schedule=None`. Duplicate IDs, unknown placement,
unsupported job/dependency/action types, multiple file or T4 dependencies,
naive guard timestamps, and action-only schedules fail explicitly. Additional
source job types and dependency cardinalities remain future importer slices.

Refs: artio-orchestra-scheduler-mapping section Tidal.
