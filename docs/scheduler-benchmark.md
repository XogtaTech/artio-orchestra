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

Environment: macOS 26.5.2 arm64, Python 3.9.6. The benchmark uses the production `SchedulerLoop`, `MasterScheduler`, cron evaluation, deterministic dispatch construction, and in-memory SQLite dispatch ledger. Its dispatcher records when each job reaches the dispatch boundary.

`time-to-dispatch` is measured from cycle start to each dispatch call, so it includes queue position within the 10,000-job cycle. It is not network round-trip latency.

## Reproduce

```bash
cd artio-orchestra
PYTHONPATH=libs/artio_orchestra_core/src:libs/artio_orchestra_calendar/src:master/src \
  python tools/benchmark_scheduler.py --jobs 10000
```

The script rejects fewer than 10,000 jobs and prints machine-readable JSON.

## Scope and next benchmark

This baseline excludes Kafka serialization and acknowledgement, PostgreSQL, leader contention, API traffic, agent pickup, workload launch, network delay, and multi-project fairness. It uses one warm process and one measurement cycle. Results should only be compared on the same commit, runtime, hardware, storage backend, and job mix.

Before publishing an enterprise capacity claim, run a separate deployment benchmark with PostgreSQL, secured Kafka, at least two scheduler replicas, 10,000+ mixed time/event/dependency jobs, sustained arrivals, agent consumers, and failure injection. Report cold/warm trials, p50/p95/p99 dispatch-to-Kafka and dispatch-to-agent latency, throughput, CPU, memory, database lock time, backlog recovery, and zero duplicate/missed dispatch verification.
