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
