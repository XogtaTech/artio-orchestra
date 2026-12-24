# migration/controlm - Control-M importer

The importer converts a conservative subset of Control-M Automation API JSON
into native `JobDefinition` and `ScheduledJob` models. Deployment-specific
connection profiles are bound to Artio Orchestra target environments, images, and runtime
identity references through `ControlMImportContext`.

```python
from artio_orchestra_migration.controlm import ControlMImportContext, import_controlm_json

results = import_controlm_json(export_document, ControlMImportContext(...))
```

Current mappings:

- `Job:Command` -> local-pod shell launch
- `Folder` and `SmartFolder` -> schedule group
- `ConnectionProfile` -> caller-supplied target environment binding
- `When.FromTime`, weekdays, months, and calendar -> T1 time trigger
- `EventsToWaitFor` -> named-token T3 dependencies
- `EventsToAdd` -> success `SET_SIGNAL` actions
- one quantitative resource -> global T5 requirement
- one shared/exclusive control resource -> launch pool and lock mode
- notify, rerun, add-event, and same-export run `IfActions` -> standard post-run actions
- `RerunLimit` above 0 -> `recovery_policy.restart`, which retries once; the
  job's `warnings` say so

Top-level jobs without triggers return `schedule=None`. Unsupported job/action
types, cyclic schedules, unknown profiles, multiple resources of either kind,
and actions without a persistable schedule fail explicitly. Cyclic schedules,
full rule-based calendar expressions, cross-export run targets, and additional
Do-actions remain future importer slices.

Refs: artio-orchestra-scheduler-mapping section Control-M.
