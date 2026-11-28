# Retention and Recovery Policy

Artio Orchestra retention is bounded, process-owned, and observable. Purges run in batches and use timezone-aware cutoffs. A purge never removes active work, pending delivery, claimed delivery, or a live scheduler projection.

Artio Orchestra uses two retention tiers:

- **Hot operational projection**: scheduler runs, queues, notifications, and audit records use bounded retention.
- **Cold governance evidence**: artifacts, evidence events, and OpenLineage events are append-only and are never passed to `MasterRetentionCoordinator`.

## Purge Domains

The scheduled cleanup loops cover these domains:

- Agent completed execution journal rows.
- Master terminal scheduler runs.
- Consumed scheduler events.
- Released resource reservations.
- Broker-confirmed dispatch outbox rows.
- Sent notification outbox rows.
- Operator audit records.

`ARTIO_ORCHESTRA_RETENTION_DAYS` controls the default age, `ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS` controls the cleanup interval, and `ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE` bounds each store operation. Defaults are 30 days, one hour, and 1000 rows.

## Live Projections

The following records are intentionally not age-purged:

- Latest scheduler job outcomes, because dependency evaluation reads them.
- Scheduler signals, because they are persistent dependency latches.
- Latest child heartbeats, because deleting them changes `STALE` health to `UNREPORTED`.
- Outcome message identities, because they prevent duplicate post-run actions.
- Governance artifacts, evidence events, and OpenLineage events, because they form the audit record.

These projections are compact current state rather than append-only history. Historical run detail is retained in scheduler run records until its terminal retention cutoff; outcome and heartbeat contracts remain reconstructible from Kafka replay and the durable scheduler or Agent stores.

## Operational Backup Before Purge

Operators must take a SQLite online backup before changing retention settings or performing an exceptional purge. The backup is the immutable archive snapshot for the retention window:

```sh
python -m artio_orchestra_master.recovery backup \
	--database "$ARTIO_ORCHESTRA_STATE_DATABASE" \
	--directory "$ARTIO_ORCHESTRA_ARCHIVE_DIRECTORY" \
	--retention-days 30
```

The Master chart runs this online backup on a configurable interval in SQLite
and split modes. Each archive has a SHA-256 manifest and passes SQLite integrity
verification before atomic publication. Copy the backup PVC to encrypted
off-cluster storage according to the organization's recovery policy.

Archives must be encrypted at rest, access-controlled to operators, timestamped with the database schema version, and retained according to the organization's backup policy. The archive is not used as a live queue and is never mounted as the active database.

## WORM Evidence Export

`EvidenceWormExporter` takes a deterministic snapshot of all governance records for one project, writes canonical NDJSON to a content-addressed URI, and records its checkpoint only after the sink accepts the object. An unchanged snapshot is not written twice; newly appended evidence creates a new immutable object.

Deployment provides a sink with this contract:

```python
sink.put_if_absent(uri, payload, sha256=digest, object_lock=True)
```

The adapter must reject overwrite, verify the supplied SHA-256 digest, enable provider object lock or equivalent WORM retention, encrypt in transit and at rest, and apply the project's regulatory retention period. A normal object-store upload without enforced retention does not satisfy this contract.

The archive is a cold evidence tier, not an operational backup. Database backup and WORM export must both run: the former restores service, while the latter preserves independently durable evidence.

## Restore Drill

Restore into a new database path and verify integrity before promotion:

```sh
python -m artio_orchestra_master.recovery restore \
	--backup "$ARTIO_ORCHESTRA_ARCHIVE_PATH" \
	--destination "$ARTIO_ORCHESTRA_RESTORE_DATABASE"
```

A restore drill must verify scheduler run lookup, pending dispatch and notification delivery, active resource capacity, audit listing, child health projection, and Agent execution-journal recovery. Promotion requires stopping writers, replacing the active database atomically, and restarting the owning process so its readiness checks re-open the restored state.

## Metrics

Master retention loops persist counters in the shared SQLite database and expose them from `GET /metrics` in Prometheus text format. The metrics include total cleanup runs, total rows purged, per-domain purge totals, the last cleanup timestamp, and cleanup failures.
