# Migration importer validation corpus

The checked-in corpus validates the commercial migration boundary without
requiring licensed scheduler installations or customer exports. Each case runs:

1. vendor export text into its source-specific importer;
2. imported jobs into `PostgresEnvironmentRegistry` in dependency order;
3. imported schedules into `PostgresScheduleStore`;
4. both stores through close and reopen; and
5. rehydrated `JobDefinition` and `ScheduledJob` objects against the imported
   objects for exact equality.

This is a canonical Artio Orchestra round trip, not a claim that Artio Orchestra can regenerate a
vendor-native export. No source-format exporter exists. Unsupported constructs
fail closed in the source-specific unit suites instead of being silently lost.

Run the complete migration validation surface with:

```bash
ARTIO_ORCHESTRA_TEST_POSTGRES_DSN=postgresql://... python -m pytest -q tests/migration
```

The round trip needs PostgreSQL; each test gets an empty schema of that
database and drops it afterwards. Without the variable those tests skip.

## Corpus inventory

| Source | Fixture | Imported jobs | Scheduled jobs | Durable round trip |
|---|---|---:|---:|---|
| AutoSys | `tests/migration/fixtures/autosys/finance_close.jil` | 4 | 2 | Registry and schedule equality after reopen |
| Control-M | `tests/migration/fixtures/controlm/finance_close.json` | 2 | 1 | Registry and schedule equality after reopen |
| Tidal | `tests/migration/fixtures/tidal/finance_close.json` | 3 | 1 | Registry and schedule equality after reopen |

## AutoSys JIL coverage

| Construct | Corpus state |
|---|---|
| Command jobs and manual jobs | Covered |
| Descriptions, commands, reruns (as one retry), and termination timeout | Covered |
| Multiple run times, weekdays, and business calendars | Covered |
| Success/done/failure conditions with ALL/ANY logic | Covered |
| Dependency lookback and exit-code mapping | Covered by importer unit corpus |
| Box membership through `box_name` | Covered |
| File arrival, minimum size, and failure notification | Covered |
| Box job definitions, nested/mixed Boolean conditions, and unsupported alarms | Rejected explicitly |

## Control-M JSON coverage

| Construct | Corpus state |
|---|---|
| Smart folders, folder defaults, and command jobs | Covered |
| Connection-profile environment binding | Covered |
| Run time, weekdays, months, and business calendar | Covered |
| Input/output events and quantitative resource | Covered |
| Exclusive control resource | Covered |
| Notify, rerun, and same-folder downstream actions | Covered |
| Script jobs, cyclic schedules, multiple quantitative resources, unsupported event dates/actions, and missing downstream targets | Rejected explicitly |

## Tidal JSON coverage

| Construct | Corpus state |
|---|---|
| Groups, command jobs, and agent-list binding | Covered |
| Calendar times, weekdays, months, and business calendar | Covered |
| Earliest/latest/completion guards | Covered |
| Job, file, and variable dependencies | Covered |
| Dependency conditions and ALL logic | Covered |
| Output events, notification, rerun, and signal actions | Covered |
| Retries, timeout, and enabled state | Covered |
| Unknown agents, ambiguous bindings, multiple file/event dependencies, invalid guards, and unsupported job types | Rejected explicitly |

## Review rule

A new supported vendor construct must add or extend a source fixture, preserve
through the durable round trip, and move from `Rejected explicitly` to
`Covered`. A parser change that silently drops an unreported construct is a
regression even when the import call succeeds.