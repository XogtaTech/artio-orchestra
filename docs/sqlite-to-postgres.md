# SQLite to PostgreSQL transfer

Use the installed `artio-orchestra` command to transfer every Master-owned data table from
one SQLite state database into PostgreSQL. The tool applies the PostgreSQL schema
catalog, validates every source and destination column, copies rows in dependency
order, and verifies per-table row counts before committing.

## Before transfer

1. Stop the Master API, scheduler, outcome consumer, notification worker, and any
   other process that writes the source database or destination PostgreSQL schema.
2. Back up `ARTIO_ORCHESTRA_STATE_DATABASE` and retain the backup until the PostgreSQL
   deployment has been verified.
3. Use a dedicated empty PostgreSQL database or schema. The schema-version table
   created by `migrate_postgres` does not count as application data.
4. Make the SQLite file and PostgreSQL secret available in the container running
   the CLI.

Set the existing Master PostgreSQL DSN environment variable and run:

```bash
export ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN='postgresql://artio-orchestra@postgres.internal/artio-orchestra'
artio-orchestra storage transfer-sqlite \
  --source /var/lib/artio-orchestra/master.db \
  --json
```

The command opens SQLite with `mode=ro` and establishes a stable read transaction.
It refuses a destination containing any Master data by default. All inserts and
row-count checks use one PostgreSQL transaction, so an insert, constraint, schema,
or verification failure rolls back every transferred row.

`--allow-non-empty` permits append-only transfer into a destination that already
contains data. It never truncates, updates, or overwrites rows; conflicting keys
still fail and roll back the transaction. Use this option only after independently
proving that the source and destination key spaces do not overlap.

After a successful count report, configure
`ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND=postgres` with the same
`ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN`, restart the Master processes, and verify their
health before retiring the SQLite volume.

## Scope

The ordered catalog includes the environment/job registry and every process-owned
Master store: schedules, dispatch and scheduler state, dispatch and notification
outboxes, run requests, audit records, calendars, post-run actions, heartbeats,
retention metrics, and the scheduler leader lease. Kafka consumer retry state and
Airflow metadata are separate owners and are not transferred.