# Scheduler throughput baseline

Date: 2026-08-02

This is a reproducible local scheduler baseline, not a claim about end-to-end Kafka or agent performance.

## Result

A single Artio Orchestra scheduler cycle evaluated and dispatched 10,000 due jobs:

| Measure | Result |
|---|---:|
| Jobs evaluated | 10,000 |
| Jobs dispatched | 10,000 |
| Cycle duration | 2.233174 seconds |
| Throughput | 4,477.93 jobs/second |
| Cumulative time-to-dispatch p50 | 1,113.017 ms |
| Cumulative time-to-dispatch p95 | 2,121.593 ms |
| Cumulative time-to-dispatch p99 | 2,210.614 ms |
| Cumulative time-to-dispatch max | 2,233.085 ms |

Environment: macOS 26.5.2 arm64, Python 3.9.6. The benchmark uses the production `SchedulerLoop`, `MasterScheduler`, cron evaluation, and deterministic dispatch construction. Its dispatcher records when each job reaches the dispatch boundary. This result was measured with the in-memory SQLite dispatch ledger the tool used then.

The tool now claims slots in a PostgreSQL dispatch ledger, the one production uses, so its numbers are not comparable with the table above.

## PostgreSQL ledger, 2026-12-05

macOS arm64, Python 3.14, PostgreSQL 17 in a local container reached in 0.28 ms per round trip; 10,000 due jobs, best of three runs.

| Ledger | Throughput | Database work per job |
|---|---:|---|
| Before | 192 jobs/second | 4 transactions: about 15 round trips, 3 commits, a Master-wide advisory lock on every claim |
| After | 925 jobs/second | 2 single-statement commits (claim, then mark dispatched); cursors read and written once per pass |

Before, 97% of the cycle was the ledger's four calls per job, each paying psycopg's BEGIN and COMMIT round trips around one or two statements: the claim 2.0 ms, the dispatched mark 1.05 ms, the cursor advance 1.03 ms and the cursor read 0.92 ms. Now a claim is one atomic statement (the row's primary key keeps two schedulers from claiming the same slot, so no lock is taken), run in autocommit as one round trip; the dispatched mark is the same; and the pass reads every cursor in one query and writes them in one statement at its end.

What remains per job is two durable commits: the claim before the dispatch, and the dispatched mark after it. Batching those would widen the window in which a crash could dispatch a slot twice, so it is a design decision, not a tuning one. In a deployment the dispatcher also writes the dispatch outbox, which this tool replaces with an in-memory recorder.

`time-to-dispatch` is measured from cycle start to each dispatch call, so it includes queue position within the 10,000-job cycle. It is not network round-trip latency.

## Partitioned scheduling, 2026-12-05

Scheduling is partitioned by Agent (see `master/src/artio_orchestra_master/scheduler_partitions.py`): each scheduler replica evaluates only the scheduling units it holds a lease on, so replicas add throughput instead of standing by. `--schedulers N` runs N schedulers at once, each in its own process with its own connection and ledger, each over its own unit of 10,000 due jobs, against one PostgreSQL. A barrier starts their cycles together; total throughput is all dispatches over the time from the first cycle's start to the last one's end.

macOS 26.7 arm64 (12 cores), Python 3.14.7, PostgreSQL 17.12 in a container on a 4-CPU Docker VM (shared with other, mostly idle containers), default settings (`synchronous_commit=on`, `fsync=on`). Three runs each; they agreed within 0.2%, the median is shown.

| Schedulers | Per scheduler | Total | Scaling |
|---:|---:|---:|---:|
| 1 | 937 jobs/second | 937 jobs/second | 1.0x |
| 2 | 975 jobs/second each | 1,949 jobs/second | 2.1x |
| 4 | 754-756 jobs/second each | 3,015 jobs/second | 3.2x |

Two schedulers scale linearly. At four, each slows by a quarter; the database's CPU stayed near half of one core, and with `synchronous_commit=off` (a diagnostic only, never a production setting) the same run reached 3,941 jobs/second, 985-991 each. So the four-scheduler ceiling here is the WAL flush every claim and dispatched mark waits for, on this VM's disk, not locking between the schedulers: no claim takes a shared lock, and units never share a row.

The timed pass is the pass alone. Each process is given a fixed assignment (its own unit; the first also holds the fallback unit, which has no jobs), so lease balancing is not in the measurement; in a deployment it costs a replica two statements a pass once the split has settled (a heartbeat, and one statement renewing every lease it holds).

```bash
python tools/benchmark_scheduler.py --schedulers 4 --jobs 10000 --postgres-dsn postgresql://...
```

`--jobs` is per unit in this mode. Without `--schedulers` the tool runs the single-scheduler measurement above and prints the same output as before.

## Reproduce

```bash
cd artio-orchestra
python tools/benchmark_scheduler.py --jobs 10000 --postgres-dsn postgresql://...
```

`--postgres-dsn` defaults to `ARTIO_ORCHESTRA_POSTGRES_DSN`, or to the file `ARTIO_ORCHESTRA_POSTGRES_DSN_FILE` names when the DSN carries a password. The run creates a scratch schema in that database and drops it afterwards, so it starts from an empty ledger and leaves nothing behind. The script rejects fewer than 10,000 jobs and prints machine-readable JSON.

## Scope and next benchmark

This baseline excludes Kafka serialization and acknowledgement, the dispatch outbox, lease balancing, API traffic, agent pickup, workload launch, network delay, and multi-project fairness. It uses one warm process and one measurement cycle. Results should only be compared on the same commit, runtime, hardware, storage backend, and job mix.

Before publishing an enterprise capacity claim, run a separate deployment benchmark with PostgreSQL, secured Kafka, at least two scheduler replicas, 10,000+ mixed time/event/dependency jobs, sustained arrivals, agent consumers, and failure injection. Report cold/warm trials, p50/p95/p99 dispatch-to-Kafka and dispatch-to-agent latency, throughput, CPU, memory, database lock time, backlog recovery, and zero duplicate/missed dispatch verification.
