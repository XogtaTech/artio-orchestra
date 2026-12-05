import importlib.util
from pathlib import Path

import pytest


PATH = Path(__file__).parents[2] / "tools" / "benchmark_scheduler.py"
SPEC = importlib.util.spec_from_file_location("scheduler_benchmark", PATH)
MODULE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(MODULE)


def test_benchmark_builds_distinct_due_jobs() -> None:
    jobs = MODULE.build_jobs(3)

    assert [job.job.job_id for job in jobs] == ["job-00000", "job-00001", "job-00002"]
    assert all(job.time_trigger.cron == "* * * * *" for job in jobs)


@pytest.mark.parametrize("count", [0, 9999])
def test_benchmark_refuses_non_qualifying_job_counts(count) -> None:
    with pytest.raises(ValueError, match="at least 10000"):
        MODULE.run(count)


def test_percentile_uses_nearest_rank() -> None:
    values = list(range(1, 101))

    assert MODULE.percentile(values, 0.50) == 50
    assert MODULE.percentile(values, 0.95) == 95
    assert MODULE.percentile(values, 0.99) == 99


def test_partitioned_benchmark_gives_each_unit_its_own_jobs() -> None:
    first = MODULE.build_jobs(2, "unit-0")
    second = MODULE.build_jobs(2, "unit-1")

    assert [job.job.job_id for job in first + second] == [
        "unit-0-job-00000", "unit-0-job-00001", "unit-1-job-00000", "unit-1-job-00001",
    ]
    assert {job.job.launch_spec.target_environment_ref for job in second} == {"unit-1"}


@pytest.mark.parametrize("schedulers, count, message", [(0, 10000, "at least 1"), (2, 9999, "at least 10000")])
def test_partitioned_benchmark_refuses_bad_arguments(schedulers, count, message) -> None:
    with pytest.raises(ValueError, match=message):
        MODULE.run_partitioned(schedulers, count, "postgresql://unused")
