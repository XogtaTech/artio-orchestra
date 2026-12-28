# Retention and Recovery Policy

Artio Orchestra retention is bounded, process-owned, and observable. Purges run in batches and use timezone-aware cutoffs. A purge never removes active work, pending delivery, claimed delivery, or a live scheduler projection.

Artio Orchestra uses two retention tiers:

- **Hot operational projection**: scheduler runs, queues, notifications, and audit records use bounded retention.
- **Cold governance evidence**: artifacts, evidence events, and OpenLineage events are append-only and are never passed to `MasterRetentionCoordinator`.

## Purge Domains

The scheduled cleanup loops cover these domains:

- Agent completed execution journal rows.
- Agent managed-runtime results.
- Agent consumer retry history.
- Master terminal scheduler runs, with their attempts.
- PostgreSQL transport messages.
- Consumed scheduler events.
- Released resource reservations.
- Broker-confirmed dispatch outbox rows.
- Sent notification outbox rows.
- Operator audit records, each purge leaving a checkpoint (see [Operator audit log](#operator-audit-log)).

`ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS` (default 365) controls the age of operator audit records and nothing else. `ARTIO_ORCHESTRA_RETENTION_DAYS` controls the age of everything else in the list, `ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS` controls the cleanup interval, and `ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE` is the number of rows a purge removes from one table in one transaction. Defaults are 30 days, one hour, and 1000 rows. Both ages are whole days, at least 1.

A cleanup run takes one batch from each table in turn, and goes round again among those still behind, for about a second in all; every table gets at least one batch. While any table still has overdue rows, the next run follows ten seconds later, for those tables only, instead of after the full interval. A backlog, or a shortened retention period, therefore drains by itself.

Every purge finds its rows by an index on their age; the audit log and the transport's messages are read in order from their oldest, one probe per project or topic. Processes that purge the same table at once (the scheduler and the outcome consumer, or an Agent's replicas) each take different rows: a purge skips what another has locked, and does not wait for it. (Purges of one project's audit log take turns.) A purge locks only the rows it removes, which are finished, and never takes the lock under which the scheduler claims work.

Measured on PostgreSQL 17.12 with default settings in a container on a laptop, one million rows in each of the five Master tables and half of them overdue: the scheduler, the outcome consumer and notification delivery, purging at the same time, removed the 2.5 million overdue rows in 56 seconds. A batch took 3 to 5 ms (median, by table). A concurrent writer's median stayed at 6 ms, its 99th percentile went from 9 to 14 ms, and its slowest write from 14 to 213 ms.

The attempts, transport messages and Agent journal were measured the same way, with 1.6 GB of rows: an outcome consumer and an Agent removed 2.4 million overdue rows in 78 seconds, at 2 to 6 ms a batch (median, by table). A process that published, read, acknowledged and journalled a message meanwhile kept a median of 7 ms; its 99th percentile went from 29 to 74 ms and its slowest from 38 to 746 ms.

The Master chart sets them from `master.retention.days`, `auditDays`, `batchSize` and `purgeIntervalSeconds`. The outcome consumer purges the audit log, so outside the chart set `ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS` there. An Agent reads the same variables, except the audit one, for its own journal; the Agent chart sets them from `agent.retention.days`, `batchSize` and `purgeIntervalSeconds`. Agents that share a journal database purge each other's rows, so the shortest `days` among them applies.

### When a row may go

Age alone does not make these rows safe to delete:

| Table | Deleted when, besides being older than the retention period | Why that is safe | Purged by |
|---|---|---|---|
| `scheduler_run_attempts` | Its run is purged, in the same transaction | Attempts are read only as part of their run. A run with a retry under way has no end time and stays, with all its attempts. So does a `COMMITTED_PENDING` run, at any age, until its evidence is delivered: the evidence is delivered to that row, and the jobs that depend on the run wait for it. The evidence archive, signed bundles and `reconstruct` read the governance tables, not these. | Scheduler, outcome consumer |
| `scheduler_run_attempts` without a run | Left by versions before v1.6.7, which purged only the run | An attempt is written in its run's transaction, so it is never waiting for one | Scheduler, outcome consumer |
| `artio_orchestra_bus_messages` | Every consumer group known for its topic has committed it | A pending, claimed or redeliverable message is above its group's committed offset. Duplicates are recognised by message id in other tables, not from the bus. | Outcome consumer, on the PostgreSQL transport. An Agent's role may not delete messages. |
| `agent_executions` | It is `COMPLETED`: its outcome is published | An `ACTIVE` row says whose the job is (`owner`, `lease_expires_at`), whether and as what process it was started (`local_job`), and holds a cancellation that is not carried out yet. The outcome of a finished job stays in the row (`final_outcome`, status `ACTIVE`) until then, and is removed with the change to `COMPLETED`. Whoever is given the dispatch publishes it from there and does not run the job again. | Agent |
| `agent_watch_arrivals` | Its file has not been seen in its directory for 400 days, or for the retention period when that is longer | While the file is there, its row is what keeps it from releasing another run. A job whose watch has not looked for that long would run on it again. `agent_watched_jobs` and `agent_watch_agents` have one row for each job and Agent and are never purged. | Agent |
| `agent_managed_results` | No execution still under way has its handle | A result is read by the handle in the journal until the outcome is reported and the execution completes, and never after. Reading it does not delete it, so an Agent that stops before reporting can read it again. | Agent |
| `agent_consumer_retries` | Its record is acknowledged (`COMPLETED`), which includes a poison message once it is in the dead letters | An acknowledged record is not redelivered. `RETRYING` and `EXHAUSTED` rows stay whatever their age: without its row a poison message would start its attempts again. | Agent |

On the PostgreSQL transport this means:

- **An idle consumer group keeps its topic's messages.** That is what lets an Agent return after a long absence. When you retire an Agent, remove its groups, or its project's topics grow: `DELETE FROM artio_orchestra_bus_offsets WHERE consumer_group IN ('artio-orchestra-agent-<id>', 'artio-orchestra-agent-<id>-control')`.
- **An Agent becomes known at its first poll.** A dispatch to an Agent that has never connected can be purged after the retention period, if another Agent of the project has read the topic.
- **Dead letters are never purged** (topic `artio-orchestra.<tenant>.dead-letter`). The row is the only copy of the message that failed. No consumer group reads them, and `artio-orchestra dead-letter inspect` and `replay --dead-letter-id` join none. `replay` without an id does: what it has replayed is then purged like any other message once past the retention period. Delete the rest once you have dealt with them.

### Clearing dead letters that were never errors

Before v1.6.7, every Agent dead-lettered the dispatches of the other Agents of its project, though each ran where it was meant to. On the PostgreSQL transport they are still there. Their error is `ValueError` with the message `work targets <agent>, not <agent>`, which nothing else produces and v1.6.7 no longer does. This lists them:

```sql
-- dispatches for another Agent
SELECT offset_id, topic, published_at FROM artio_orchestra_bus_messages
WHERE topic LIKE '%.dead-letter' AND payload LIKE '%ValueError%work targets %, not %'
ORDER BY offset_id;
```

To clear them, run the same `WHERE` with `DELETE FROM artio_orchestra_bus_messages`. Do not replay them. On Kafka the dead-letter topic's own retention removes them; `artio-orchestra dead-letter inspect` shows the same message in `error_message`.

### Finding a message an earlier version passed over

On the PostgreSQL transport, versions before v1.6.7 could commit a consumer group past a message it had never received, when two processes published to one topic at the same moment or two replicas or groups polled it at the same moment. The message was then never delivered. A committed offset no longer passes a message its group has not acknowledged. The lost message is still in the bus database, because no version before v1.6.7 purged it, and v1.6.7 purges no message until one retention period (30 days by default) after a Master of that version first started. Look within that time.

These queries only read. In the bus database, the dispatches an Agent's group committed past that have no outcome and that it did not dead-letter:

```sql
-- passed-over dispatches
SELECT m.offset_id, m.topic, o.consumer_group, m.published_at,
       encode(substring(m.payload FROM 2 FOR 36), 'escape') AS message_id
FROM artio_orchestra_bus_messages m
JOIN artio_orchestra_bus_offsets o ON o.topic = m.topic AND m.offset_id <= o.committed_offset
WHERE m.topic LIKE '%.work.dispatch'
  AND o.consumer_group LIKE 'artio-orchestra-agent-%'
  AND position(convert_to(chr(2 * length(o.consumer_group) - 44) || substr(o.consumer_group, 23), 'UTF8') IN m.payload) > 0
  AND NOT EXISTS (
      SELECT 1 FROM artio_orchestra_bus_messages r
      WHERE r.topic LIKE '%.outcomes'
        AND substring(r.payload FROM 39 FOR 36) = substring(m.payload FROM 2 FOR 36))
  AND NOT EXISTS (
      SELECT 1 FROM artio_orchestra_bus_messages d
      WHERE d.topic LIKE '%.dead-letter'
        AND position(substring(m.payload FROM 2 FOR 36) IN d.payload) > 0
        AND position(convert_to(chr(2 * length(o.consumer_group)) || o.consumer_group, 'UTF8') IN d.payload) > 0)
ORDER BY m.offset_id;
```

In the Master database, every dispatch still waiting for its final outcome. One that is old and not running lost either its dispatch, and is in the first list, or its outcome:

```sql
-- dispatches without a final outcome
SELECT message_id, project_id, job_id, dispatched_at
FROM scheduler_inflight ORDER BY dispatched_at;
```

For one that is not in the first list, look in the bus database for its outcomes:

```sql
-- outcomes of one dispatch
SELECT offset_id, topic, published_at FROM artio_orchestra_bus_messages
WHERE topic LIKE '%.outcomes'
  AND substring(payload FROM 39 FOR 36) = convert_to('<message_id>', 'UTF8')
ORDER BY offset_id;
```

To deliver a passed-over message now, publish it again: `INSERT INTO artio_orchestra_bus_messages (topic, key, payload) SELECT topic, key, payload FROM artio_orchestra_bus_messages WHERE offset_id = <offset_id>`. A dispatch then runs, with the parameters of its original slot, so decide first whether the job is still wanted. An outcome already recorded is recognised by its message id and ignored.

## Live Projections

The purge also covers these Master tables, each by a rule of its own:

| Table | Deleted when, besides being older than the retention period | Why that is safe | Purged by |
|---|---|---|---|
| `scheduler_dispatches`, `scheduler_skipped_slots` | The slot is not its job's newest one in the table, and the job's cursor has passed it | The row is what keeps a slot from being dispatched again. Two evaluations come back to an old slot: a time trigger catching up from its cursor, and a job that waits for others, which is evaluated at the moment they last finished. Both keep their row. | Scheduler |
| `run_requests` | The request was dispatched, rejected or cancelled | A request still to dispatch stays, whatever its age. A repeated request id is recognised for as long as the row is kept. | Scheduler |
| `consumer_retries` | Its record is acknowledged (`COMPLETED`), which includes a poison message once it is in the dead letters | As for the Agent's `agent_consumer_retries` | Outcome consumer |

These are never purged. Some hold one row per job, signal or child and do not grow with the number of runs; those marked with a size do.

| Kept | Why | Size |
|---|---|---|
| Latest job outcomes (`scheduler_job_outcomes`) | Dependency evaluation reads them | |
| Signals (`scheduler_signals`) and events nobody has consumed (`scheduler_events`) | A job may still be waiting for them | |
| Dispatches without a final outcome (`scheduler_inflight`) | Each holds a concurrency slot of its job, and is removed by the outcome | |
| Latest child heartbeats (`child_heartbeats`) | Deleting one changes `STALE` health to `UNREPORTED` | |
| Outcome message ids (`scheduler_outcome_messages`) | An outcome can arrive again long after it was first recorded: Kafka offsets reset, dead letters replayed. Its id is what stops its signals from being raised again. | 200 bytes per outcome message |
| Post-run actions done (`post_run_action_executions`, `post_run_action_reruns`) | The same: without them a repeated outcome would start its reruns and downstream jobs again, and a rerun could be rerun without end | 200 and 350 bytes per action |
| Run trends (`run_trend_events`) | Trend charts and deadline predictions read the whole history. They are kept apart from the runs so that purging a run does not change them. | 390 bytes per run |
| Metered workloads (`metered_workloads`) | The record of what was used, for any past month | 200 bytes per dispatch |
| Governance artifacts, evidence events, OpenLineage events, signed bundles, and the archive's index | They form the audit record | |

A site with 10,000 runs a day, each with two outcome messages and one action, adds about 12 MB a day of these, or 4.3 GB a year.

## Operational Backup Before Purge

Operators must take a PostgreSQL backup of the Master database before changing retention settings or performing an exceptional purge. The backup is the immutable archive snapshot for the retention window:

```sh
pg_dump --format=custom --file "$ARTIO_ORCHESTRA_ARCHIVE_DIRECTORY/master-$(date -u +%Y%m%dT%H%M%SZ).dump" \
	"$ARTIO_ORCHESTRA_POSTGRES_DSN"
```

The PostgreSQL chart (`deploy/helm/postgres`) runs custom-format dumps on a
schedule and can verify a restore; a managed PostgreSQL service's backup policy
serves the same purpose. Copy the backups to encrypted off-cluster storage
according to the organization's recovery policy.

Archives must be encrypted at rest, access-controlled to operators, timestamped with the database schema version, and retained according to the organization's backup policy. The archive is not used as a live queue and is never mounted as the active database.

## WORM Evidence Export

Governance records (artifacts, evidence events, OpenLineage events and signed bundles) are exported to write-once storage as an append-only chain of segments per project. `EvidenceSegmentExporter` does the work; `artio-orchestra evidence-archive` runs it.

**Archive order and cursor.** Every governance row carries an archive key: the id of the transaction that inserted it (`archive_xid`, a `xid8`) and a number from one sequence shared by the governance tables (`archive_seq`). The exporter reads rows in key order, a page at a time, and reads only rows of transactions that have finished: the PostgreSQL snapshot horizon (`pg_snapshot_xmin`) bounds every page. A row can therefore never appear behind the cursor, even when the transaction that inserted it committed after later ones. A transaction left open holds back the export of rows committed after it started until it ends; the backlog metric shows this.

**Segments.** Each page becomes one segment object: a header line, then one canonical NDJSON line per record, each carrying its kind, archive key and record. The header names the project, the segment's sequence number, its key range (`after` exclusive, `last` inclusive) and the SHA-256 of the previous segment, so the objects form a hash chain:

```text
<prefix>/<project>/segments/<sequence, 20 digits>-sha256-<digest>.ndjson
```

The page size (default 1000 records) and 32 MiB of records, whichever comes first, bound what an export holds in memory, whatever the length of the history; a test measures this across tenfold growth.

**Index and resumption.** `evidence_archive_segments` is the index, and its last written segment is the durable cursor. A segment is recorded as `pending` with its key range fixed before its object is written, and is marked `written` only after the sink accepts it. An export that stops in between finishes that same segment on its next run: the range is fixed and governance records are append-only, so it is rebuilt to the same bytes and the same URI. A written segment is never written again, and a project's segments meet exactly: each starts where its predecessor ended. One export per project runs at a time (a PostgreSQL advisory lock).

**Nothing new.** Before reading a page, the exporter probes the governance tables' archive-key indexes for a settled row after the cursor. An unchanged project costs one index probe per table, not a read of its history.

**Sinks.** The archive prefix selects the sink:

| Prefix | Sink | Write-once guarantee |
|---|---|---|
| `file:///directory` | `FilesystemWormSink` | Creates each file exclusively, `fsync`s it and makes it read-only before linking it into place; an existing file is never replaced. Use a WORM-capable volume (for example one that commits a file to WORM when it is made read-only). |
| `s3://bucket/prefix` | `S3ObjectLockSink` | `PutObject` with `If-None-Match: *`, a SHA-256 checksum S3 verifies, and Object Lock in compliance mode for the retention period you set. The bucket must have Object Lock enabled. |

Both verify the payload's SHA-256 before writing and accept a repeat of an identical object, which is how an interrupted segment is finished. Any other sink must keep the same contract, `put_if_absent(uri, payload, sha256=digest, object_lock=True)`, `get(uri)` and `list(prefix)`: reject a different object at an existing URI, verify the digest, enforce retention, and encrypt in transit and at rest. A normal object-store upload without enforced retention does not satisfy it.

### Running it

The Master chart runs the archive as three CronJobs (`export`, `verify` and the audit log's `audit-log verify`), off by default:

```yaml
master:
  evidenceArchive:
    enabled: true
    uri: s3://evidence-bucket/orchestra    # or file:///var/lib/artio-orchestra/evidence-archive/...
    s3RetentionDays: 2555                  # required for s3://; your regulatory period
    existingClaim: ""                      # required for file://: the WORM volume's claim
    pageSize: 1000
    exportSchedule: "*/15 * * * *"
    verifySchedule: "30 3 * * *"
    verifyMaxBehind: 10000
```

The jobs use the Master image, the Master's DSN secret and its service account (give that account write access to the bucket through workload identity). The same commands run by hand:

```sh
artio-orchestra evidence-archive export --archive-uri "$ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_URI" [--project-id ID]... [--max-segments N]
artio-orchestra evidence-archive verify --archive-uri "$ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_URI" [--project-id ID]... [--max-behind N | --require-complete]
artio-orchestra evidence-archive reconstruct --archive-uri "$ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_URI" --project-id ID --output records.ndjson
```

They read the DSN like every other command (`ARTIO_ORCHESTRA_POSTGRES_DSN_FILE`, see `--postgres-dsn-env`), and `ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_URI`, `ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_PAGE_SIZE` and `ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_S3_RETENTION_DAYS` supply the defaults. `export` without `--project-id` covers every project with governance records and exits non-zero if any project failed; the others are still exported.

### Restore verification

`verify` restores each project from the index and its segments, one segment at a time, and checks every segment's digest, its place in the hash chain, that its key range meets its predecessor's, and that its records equal the database rows in that range. It also checks the signature of every archived signed bundle with the key recorded beside it. It exits non-zero on any mismatch or missing object. It then counts the governance records in the database after the last archived segment: an archive that matches but does not hold them is reported `verified, NOT CURRENT: behind by N record(s)` (`"current": false` and `"behind": N` with `--json`; gauge `artio_orchestra_evidence_archive_behind_records`). `verify` also exits non-zero when a project is more than `--max-behind` records behind (default `ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_MAX_BEHIND`, else 10000; chart `master.evidenceArchive.verifyMaxBehind`), and with `--require-complete` when any record is not archived. The count includes rows of transactions still open, which the next export takes once they commit, so `--require-complete` is for a quiet system or a final check before a cut-over. `reconstruct` writes a project's archived records, in archive order, as NDJSON. If the database itself is lost, the segment objects are self-describing: list the project's `segments/` prefix in name order and follow the header chain from the first segment (`previous_sha256` of 64 zeros).

The archive is a cold evidence tier, not an operational backup. Database backup and WORM export must both run: the former restores service, while the latter preserves independently durable evidence.

## Operator audit log

`operator_audit_records` holds one row for every mutation the Master API accepted or refused. The log is kept for `ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS` and then purged. The default, 365 days, is the 12 months of audit log history PCI DSS v4.0.1 requirement 10.5.1 asks for as a minimum; set it to what your site must keep and its database can hold. The WORM archive holds the chain's digests, not the records: raise the retention period if you must be able to produce the records themselves for longer.

**Sizing.** Plan for the records your site writes in a day, times the days you keep them, times **1,000 bytes**:

```text
audit log bytes = records per day x ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS x 1,000
```

| Records per day | 30 days | 365 days | 2,555 days (7 years) |
|---|---|---|---|
| 1,000 | 30 MB | 365 MB | 2.6 GB |
| 10,000 | 300 MB | 3.7 GB | 26 GB |
| 100,000 | 3 GB | 37 GB | 256 GB |

A record measured 680 bytes on PostgreSQL 17: 410 in the table and 270 in its three indexes, over one million records with UUID request ids, 70-character paths and 21-character operator names. The hash chain is about 225 of the 680. The other 320 bytes are headroom for space that purged records occupy until autovacuum frees it, and for longer names: each extra character of a path, operator or request id adds about one byte, and of a project id about two. Purge checkpoints are negligible, one row per batch purged. Backups and write-ahead log are extra.

To count what your site writes in a day, and what a record takes there:

```sql
SELECT count(*) FROM operator_audit_records
WHERE occurred_at >= to_char(now() AT TIME ZONE 'utc' - interval '1 day', 'YYYY-MM-DD"T"HH24:MI:SS');
SELECT pg_total_relation_size('operator_audit_records') / greatest(count(*), 1) FROM operator_audit_records;
```

**The chain.** Each project's records are numbered from 1 and linked: `record_sha256` is the SHA-256 of the previous record's digest followed by `operator-audit-record-v1`, the project, the number, `audit_id`, `request_id`, `occurred_at`, `operator_id`, `method`, `path` and `status_code`, each written as `<length in UTF-8 bytes>:<value>`. The first record's predecessor is 64 zeros. A database trigger does this at insert, holding a lock on the project's row in `operator_audit_chains`, so any number of API replicas extend one chain; projects do not wait for each other. A second trigger refuses to update a record or to delete one that no purge checkpoint covers.

**Purges.** The log is purged in batches like the other tables (see [Purge Domains](#purge-domains)). The purge removes a project's oldest records in chain order and first writes a row to `operator_audit_checkpoints`: the range and number of records removed, the last one's digest, the cutoff and the time. The remaining records continue from that digest. Checkpoints are linked to each other and are never purged. A purge verifies what it removes; if something does not verify, the purge still runs, the checkpoint records it, and every later verification reports it.

**Anchors.** `evidence-archive export` writes each chain's head (last record and last checkpoint) to the write-once archive when it has moved:

```text
<prefix>/operator-audit/<SHA-256 of the project id>/blocks/<number, 20 digits>-sha256-<digest>.json
```

Blocks are linked to each other. Verification finds them by listing the archive, not through the database.

**Verifying.**

```sh
artio-orchestra audit-log verify [--archive-uri "$ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_URI"] [--project-id ID]... [--json]
```

It exits non-zero if any project fails, and says which record or checkpoint is missing or altered. With an archive it also compares the chain with every anchor back to the last purge, and reports a project whose log is gone while its anchors remain. For an `s3://` archive it needs `s3:ListBucket`.

| Change to the log | Without the archive | With the archive |
|---|---|---|
| A record edited, or deleted from anywhere, including the newest | Detected | Detected |
| A purge checkpoint edited or deleted | Detected | Detected |
| Records, head and checkpoints all rewritten to agree with each other | **Not detected** | Detected back to the last purge, for records anchored before the rewrite |
| A project's whole log removed | **Not detected** | Detected once anchored |

What it does not detect:

- **A rewrite by a database administrator, if there is no archive.** They can disable the triggers and recompute every digest. Only the anchors, held where they cannot change them, show it. A `file://` archive is as strong as the volume's own write-once guarantee.
- **Changes to records written since the last anchor,** by the same person: the exposure is one export interval (15 minutes by default).
- **A forged purge.** Someone who can write to the database can add a checkpoint and delete the records it covers. `audit-log verify` prints the last checkpoint's cutoff and time; compare them with `ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS`.
- **Anything before the upgrade that added the chain.** Records already present are linked as they stood then; `audit-log verify` says up to which number.
- **A false record.** The chain shows a record has not changed since it was written, not that it was true.

Restoring the database from a backup loses the records written after it. `audit-log verify` with the archive reports this, correctly, until the retention purge passes the anchored records.

## Restore Drill

Restore into a new, empty database and verify it before promotion:

```sh
pg_restore --exit-on-error --no-owner --dbname "$ARTIO_ORCHESTRA_RESTORE_DSN" \
	"$ARTIO_ORCHESTRA_ARCHIVE_PATH"
```

A restore drill must verify scheduler run lookup, pending dispatch and notification delivery, active resource capacity, audit listing, child health projection, and Agent execution-journal recovery. Promotion requires stopping writers, pointing `ARTIO_ORCHESTRA_POSTGRES_DSN` at the restored database, and restarting every Master process so its readiness checks re-open the restored state.

## Metrics

Master retention loops persist counters in the shared PostgreSQL database and expose them from `GET /metrics` in Prometheus text format. The metrics include total cleanup runs, total rows purged, per-domain purge totals, the last cleanup timestamp, and cleanup failures.

The evidence archive publishes per-project series in the same place:

| Metric | Meaning |
|---|---|
| `artio_orchestra_evidence_archive_last_success_timestamp_seconds{project}` | When the last export of the project succeeded. Alert when it is older than a few export intervals. |
| `artio_orchestra_evidence_archive_backlog_records{project}` | Records not yet archived after that export. A steadily growing value means exports cannot keep up or a long transaction is holding the horizon. |
| `artio_orchestra_evidence_archive_failures_total{project}` | Failed exports. |
| `artio_orchestra_evidence_archive_restore_verified{project}` | 1 if the last restore verification reconstructed exactly the database records, 0 if it did not. |
| `artio_orchestra_evidence_archive_last_verification_timestamp_seconds{project}` | When the project was last verified. |
