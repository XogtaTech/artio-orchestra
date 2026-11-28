#!/usr/bin/env python3
"""Measure one Artio Orchestra scheduler cycle over 10,000 or more due jobs."""

import argparse
import json
import math
import platform
import time
from datetime import datetime, timezone

from artio_orchestra_calendar import CalendarRegistry
from artio_orchestra_core import ExecutionMode, LaunchSpec, RuntimeType
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.scheduler import MasterScheduler, ScheduledJob, SchedulerState, TimeTrigger
from artio_orchestra_master.scheduler_loop import SchedulerLoop, SQLiteDispatchLedger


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


def build_jobs(count):
    launch = LaunchSpec(
        runtime_type=RuntimeType.PYTHON,
        target_environment_ref="benchmark",
        execution_mode=ExecutionMode.LOCAL_POD,
        image="benchmark@sha256:" + "a" * 64,
    )
    return tuple(
        ScheduledJob(
            tenant_id="benchmark",
            child_airflow_ref="benchmark-child",
            environment_name="benchmark",
            job=JobDefinition(
                job_id="job-{:05d}".format(index),
                name="Benchmark job {:05d}".format(index),
                project_id="benchmark",
                job_type="batch",
                launch_spec=launch,
            ),
            time_trigger=TimeTrigger(time_zone="UTC", cron="* * * * *"),
        )
        for index in range(count)
    )


def run(count):
    if count < 10000:
        raise ValueError("benchmark requires at least 10000 jobs")
    jobs = build_jobs(count)
    started = time.perf_counter()
    dispatcher = MeasuringDispatcher(started)
    loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher),
        Schedules(jobs),
        States(),
        SQLiteDispatchLedger(),
    )
    result = loop.run_once(datetime(2026, 8, 2, 12, 0, tzinfo=timezone.utc))
    elapsed = time.perf_counter() - started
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
        "scope": "in-process scheduling with in-memory SQLite; excludes Kafka and agent latency",
    }


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--jobs", type=int, default=10000)
    arguments = parser.parse_args(argv)
    print(json.dumps(run(arguments.jobs), sort_keys=True, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
