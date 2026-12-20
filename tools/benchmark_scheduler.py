#!/usr/bin/env python3
"""Measure one Artio Orchestra scheduler cycle over 10,000 or more due jobs.

With --schedulers N, N schedulers run their cycle at once, in separate
processes with a connection each, over N scheduling units of --jobs due jobs
apiece, against one PostgreSQL database.
"""

import argparse
import json
import math
import multiprocessing
import os
import platform
import time
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import psycopg
from psycopg import sql
from psycopg.conninfo import make_conninfo

from artio_orchestra_calendar import CalendarRegistry
from artio_orchestra_core import ExecutionMode, LaunchSpec, RuntimeType, secretenv
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.scheduler import MasterScheduler, ScheduledJob, SchedulerState, TimeTrigger
from artio_orchestra_master.scheduler_loop import PostgresDispatchLedger, SchedulerLoop
from artio_orchestra_master.scheduler_partitions import FALLBACK_UNIT, SchedulerAssignment, compute_units


CYCLE_AT = datetime(2026, 8, 2, 12, 0, tzinfo=timezone.utc)


class Schedules:
    def __init__(self, jobs):
        self._jobs = jobs

    def scheduled_jobs(self):
        return self._jobs


class States:
    def current_state(self):
        return SchedulerState()


class MeasuringDispatcher:
    def __init__(self, started):
        self._started = started
        self.latencies_ms = []

    def dispatch(self, work, preferred_agent=None):
        self.latencies_ms.append((time.perf_counter() - self._started) * 1000)
        return work


def percentile(values, quantile):
    if not values:
        return 0.0
    ordered = sorted(values)
    index = max(0, math.ceil(quantile * len(ordered)) - 1)
    return ordered[index]


def build_jobs(count, environment="benchmark"):
    launch = LaunchSpec(
        runtime_type=RuntimeType.PYTHON,
        target_environment_ref=environment,
        execution_mode=ExecutionMode.LOCAL_POD,
        image="benchmark@sha256:" + "a" * 64,
    )
    prefix = "job-" if environment == "benchmark" else "{}-job-".format(environment)
    return tuple(
        ScheduledJob(
            tenant_id="benchmark",
            child_airflow_ref="benchmark-child",
            environment_name=environment,
            job=JobDefinition(
                job_id="{}{:05d}".format(prefix, index),
                name="Benchmark job {:05d}".format(index),
                project_id="benchmark",
                job_type="batch",
                launch_spec=launch,
            ),
            time_trigger=TimeTrigger(time_zone="UTC", cron="* * * * *"),
        )
        for index in range(count)
    )


@contextmanager
def scratch_schema(dsn):
    """A DSN whose tables live in a new, empty schema, dropped afterwards.

    The ledger remembers every slot it claims, so a second run against the
    same tables would find all 10,000 already dispatched and measure nothing.
    """
    schema = "artio_benchmark_{}".format(uuid4().hex[:12])
    with psycopg.connect(dsn, autocommit=True) as connection:
        # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark tool: the schema identifier is composed with psycopg.sql.Identifier
        connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
    try:
        yield make_conninfo(dsn, options="-c search_path={}".format(schema))
    finally:
        with psycopg.connect(dsn, autocommit=True) as connection:
            # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- benchmark tool: the schema identifier is composed with psycopg.sql.Identifier
            connection.execute(
                sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema))
            )


def run(count, postgres_dsn=None):
    if count < 10000:
        raise ValueError("benchmark requires at least 10000 jobs")
    if not postgres_dsn:
        raise ValueError("a PostgreSQL DSN is required (--postgres-dsn or ARTIO_ORCHESTRA_POSTGRES_DSN)")
    jobs = build_jobs(count)
    with scratch_schema(postgres_dsn) as dsn:
        ledger = PostgresDispatchLedger(dsn)
        try:
            started = time.perf_counter()
            dispatcher = MeasuringDispatcher(started)
            loop = SchedulerLoop(
                MasterScheduler(CalendarRegistry(), dispatcher),
                Schedules(jobs),
                States(),
                ledger,
            )
            result = loop.run_once(CYCLE_AT)
            elapsed = time.perf_counter() - started
        finally:
            ledger.close()
    latencies = dispatcher.latencies_ms
    return {
        "jobs": count,
        "evaluated": result.evaluated,
        "dispatched": result.dispatched,
        "elapsed_seconds": round(elapsed, 6),
        "throughput_jobs_per_second": round(result.dispatched / elapsed, 2),
        "time_to_dispatch_ms": {
            "p50": round(percentile(latencies, 0.50), 3),
            "p95": round(percentile(latencies, 0.95), 3),
            "p99": round(percentile(latencies, 0.99), 3),
            "max": round(max(latencies), 3),
        },
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "processor": platform.processor() or "unknown",
        },
        "scope": "in-process scheduling with a PostgreSQL dispatch ledger; excludes Kafka and agent latency",
    }


def _environments(schedulers):
    """One environment per scheduler, each served by its own Agent, so each
    is its own scheduling unit."""
    return {"unit-{}".format(index): ["agent-{}".format(index)] for index in range(schedulers)}


def _partitioned_scheduler(index, schedulers, count, dsn, barrier, results):
    """One scheduler replica: its own process, connection and ledger.

    Every replica is given every unit's jobs, as each would read them all
    from the schedule store, and an assignment holding its own unit (the
    first also holds the fallback unit, which has no jobs). The assignment
    is fixed rather than leased, so the timed pass is the pass alone; a
    replica's lease balancing costs it two statements a pass.
    """
    environments = _environments(schedulers)
    jobs = tuple(
        scheduled
        for environment in sorted(environments)
        for scheduled in build_jobs(count, environment)
    )
    units = compute_units([], environments)
    held = {units.unit_of("unit-{}".format(index))} | ({FALLBACK_UNIT} if index == 0 else set())
    assignment = SchedulerAssignment(units, frozenset(held), index == 0, timedelta(minutes=3))
    ledger = PostgresDispatchLedger(dsn)
    try:
        barrier.wait()
        started_wall = time.time()
        started = time.perf_counter()
        dispatcher = MeasuringDispatcher(started)
        loop = SchedulerLoop(
            MasterScheduler(CalendarRegistry(), dispatcher),
            Schedules(jobs),
            States(),
            ledger,
        )
        result = loop.run_once(CYCLE_AT, assignment)
        elapsed = time.perf_counter() - started
        results.put({
            "scheduler": index,
            "units": sorted(held),
            "evaluated": result.evaluated,
            "dispatched": result.dispatched,
            "started": started_wall,
            "finished": started_wall + elapsed,
            "elapsed_seconds": round(elapsed, 6),
            "throughput_jobs_per_second": round(result.dispatched / elapsed, 2),
            "time_to_dispatch_ms_p50": round(percentile(dispatcher.latencies_ms, 0.50), 3),
            "time_to_dispatch_ms_p99": round(percentile(dispatcher.latencies_ms, 0.99), 3),
        })
    finally:
        ledger.close()


def run_partitioned(schedulers, count, postgres_dsn=None):
    if schedulers < 1:
        raise ValueError("--schedulers must be at least 1")
    if count < 10000:
        raise ValueError("benchmark requires at least 10000 jobs")
    if not postgres_dsn:
        raise ValueError("a PostgreSQL DSN is required (--postgres-dsn or ARTIO_ORCHESTRA_POSTGRES_DSN)")
    context = multiprocessing.get_context("spawn")
    with scratch_schema(postgres_dsn) as dsn:
        # Migrated once here: N processes creating the same tables at once
        # would race on the catalog, and that is not what is measured.
        PostgresDispatchLedger(dsn).close()
        barrier = context.Barrier(schedulers)
        results = context.Queue()
        processes = [
            context.Process(
                target=_partitioned_scheduler,
                args=(index, schedulers, count, dsn, barrier, results),
            )
            for index in range(schedulers)
        ]
        for process in processes:
            process.start()
        per_scheduler = sorted(
            (results.get(timeout=600) for _ in processes), key=lambda item: item["scheduler"]
        )
        for process in processes:
            process.join()
        failed = [process.exitcode for process in processes if process.exitcode]
        if failed:
            raise RuntimeError("a scheduler process failed: exit codes {}".format(failed))
    dispatched = sum(item["dispatched"] for item in per_scheduler)
    wall = max(item["finished"] for item in per_scheduler) - min(item["started"] for item in per_scheduler)
    for item in per_scheduler:
        del item["started"], item["finished"]
    return {
        "schedulers": schedulers,
        "jobs_per_unit": count,
        "dispatched": dispatched,
        "wall_seconds": round(wall, 6),
        "total_throughput_jobs_per_second": round(dispatched / wall, 2),
        "per_scheduler": per_scheduler,
        "environment": {
            "python": platform.python_version(),
            "platform": platform.platform(),
            "processor": platform.processor() or "unknown",
            "cpus": os.cpu_count(),
        },
        "scope": "N scheduler processes, one unit each, one PostgreSQL dispatch ledger; "
        "excludes lease balancing, Kafka and agent latency",
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=10000, help="due jobs (per unit with --schedulers)")
    parser.add_argument(
        "--schedulers",
        type=int,
        help="run this many schedulers at once, each over its own unit of --jobs jobs",
    )
    parser.add_argument(
        "--postgres-dsn",
        help="database to benchmark against (default: ARTIO_ORCHESTRA_POSTGRES_DSN, or the "
        "file ARTIO_ORCHESTRA_POSTGRES_DSN_FILE names when the DSN has a password); "
        "the run uses a scratch schema and drops it",
    )
    secretenv.add_arguments(parser)
    arguments = parser.parse_args(argv)
    secretenv.configure_from_arguments(arguments)
    if arguments.postgres_dsn is None:
        arguments.postgres_dsn = secretenv.load("ARTIO_ORCHESTRA_POSTGRES_DSN", dsn=True) or None
    if arguments.schedulers is None:
        result = run(arguments.jobs, arguments.postgres_dsn)
    else:
        result = run_partitioned(arguments.schedulers, arguments.jobs, arguments.postgres_dsn)
    print(json.dumps(result, sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
