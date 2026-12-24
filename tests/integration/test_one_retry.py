"""How often a failed run is retried, with the real processes: the Master's
scheduler and outcome consumer and an Agent, on PostgreSQL."""

import json
import os
import subprocess
import sys
import time
from contextlib import contextmanager
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import pytest

from artio_orchestra_core import (
    DependencyCondition,
    ExecutionMode,
    JobDependency,
    LaunchSpec,
    RuntimeResources,
    RuntimeType,
)
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.recovery_policy import RecoveryPolicy
from artio_orchestra_master.registry import EnvironmentKind, JobDefinition, TargetEnvironment
from artio_orchestra_master.run_requests import PostgresRunRequestStore, RunRequest
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_master.scheduler import EventTrigger, ScheduledJob
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from tests.secret_files import secret_file

ROOT = Path(__file__).resolve().parents[2]
# Notes that it ran, then does what its last argument says.
JOB = """
import os
import sys
from pathlib import Path
tally, how = Path(sys.argv[1]), sys.argv[2]
with tally.open("a") as file:
    file.write("ran {}\\n".format(os.environ.get("ARTIO_ORCHESTRA_WATCH_FILES", "")))
runs = len(tally.read_text().splitlines())
if how == "may-have-committed":
    print("artio-run: run r-1 started \\u2014 /nowhere/r-1")
sys.exit(0 if how == "once" and runs > 1 else 1)
"""
GOVERNANCE = json.dumps({"artio_orchestra_governance": {
    "dataset_id": "ledger", "identity_audit_handle": "audit-1", "component_version": "1",
    "container_image_digest": "sha256:" + "a" * 64, "definition_version": "1"}}).encode()


@contextmanager
def _processes(dsn):
    environment = {
        **{name: value for name, value in os.environ.items() if not name.startswith("ARTIO_")},
        "ARTIO_ORCHESTRA_TENANT_ID": "xogta", "ARTIO_ORCHESTRA_REPOSITORY_ROOT": str(ROOT),
        "ARTIO_ORCHESTRA_TRANSPORT": "postgres", "ARTIO_ORCHESTRA_BUS_DATABASE_FILE": secret_file(dsn),
        "ARTIO_ORCHESTRA_POSTGRES_DSN_FILE": secret_file(dsn), "ARTIO_ORCHESTRA_SCHEDULER_POLL_SECONDS": "0.1",
        "ARTIO_ORCHESTRA_AGENT_ID": "finance-agent-a", "ARTIO_ORCHESTRA_PROJECT_ID": "finance",
        "ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF": "finance-child",
    }
    commands = (("artio_orchestra_master", "scheduler"), ("artio_orchestra_master", "outcome-consumer"),
                ("artio_orchestra_agent",))
    processes = [
        subprocess.Popen([sys.executable, "-m", *command], env=environment, cwd=ROOT,
                         stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
        for command in commands
    ]
    try:
        yield processes
        for process in processes:
            assert process.poll() is None, process.stderr.read()[-2000:]
    finally:
        for process in processes:
            process.kill()
            process.communicate()


def _register(dsn, tally, how, policy, attributes=b"", watch=None):
    registry = PostgresEnvironmentRegistry(dsn)
    registry.register(TargetEnvironment(
        environment_id="prod", name="Production", kind=EnvironmentKind.K8S_CLUSTER, project_id="finance",
        region="here", runtime_identity_ref="irsa:finance-runner", serving_agents=("finance-agent-a",)))
    job = JobDefinition(
        job_id="ledger", name="Ledger", project_id="finance", job_type="batch", recovery_policy=policy,
        extra_attributes=attributes, launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON, target_environment_ref="prod", execution_mode=ExecutionMode.LOCAL_POD,
            image="ledger:1", command=[sys.executable, "-c", JOB, str(tally), how], resources=RuntimeResources(max_concurrent=1)))
    registry.register_job(job)
    PostgresScheduleStore(registry, dsn).register(ScheduledJob(
        tenant_id="xogta", child_airflow_ref="finance-child", environment_name="production", job=job,
        event_trigger=None if watch else EventTrigger("ledger.due"), local_trigger_details=watch or {}))
    report = replace(job, job_id="report", name="Report", recovery_policy=RecoveryPolicy(), extra_attributes=b"",
                     launch_spec=replace(job.launch_spec, command=[
                         sys.executable, "-c", JOB, str(tally) + ".report", "once"]))
    Path(str(tally) + ".report").write_text("before\n")  # so that it succeeds the first time
    registry.register_job(report)
    PostgresScheduleStore(registry, dsn).register(ScheduledJob(
        tenant_id="xogta", child_airflow_ref="finance-child", environment_name="production", job=report,
        dependencies=(JobDependency(job_id="ledger", condition=DependencyCondition.SUCCESS),)))


def _settled(states, attempts, runs=1):
    """Wait until so many runs have ended with so many attempts in all, and
    nothing is on its way; then a little longer, for one attempt too many."""
    deadline = time.monotonic() + 40
    while time.monotonic() < deadline:
        found = states.list_runs("finance", job_id="ledger")
        if (
            len(found) == runs and all(run.ended_at for run in found)
            and sum(len(run.attempts) for run in found) >= attempts and not states.inflight("finance", "ledger")
        ):
            break
        time.sleep(0.1)
    time.sleep(2)
    return sorted(states.list_runs("finance", job_id="ledger"), key=lambda run: run.started_at)


@pytest.mark.parametrize("how,attempts,status,alerts", (
    ("always", 2, "FAILED", 2),
    ("once", 2, "SUCCESS", 1),
    ("may-have-committed", 1, "FAILED", 1),
))
def test_a_failed_run_is_retried_once(postgres_dsn, tmp_path, how, attempts, status, alerts) -> None:
    tally = tmp_path / "tally"
    _register(postgres_dsn, tally, how, RecoveryPolicy(restart=True, escalation_channels=("ops",)),
              GOVERNANCE if how == "may-have-committed" else b"")
    states, notifications = PostgresSchedulerStateStore(postgres_dsn), PostgresNotificationOutbox(postgres_dsn)
    with _processes(postgres_dsn):
        states.record_event("finance", "ledger.due")
        (run,) = _settled(states, attempts)
        assert len(tally.read_text().splitlines()) == attempts
        assert run.status.value == status
        assert [attempt.attempt_number for attempt in run.attempts] == list(range(attempts))
        sent = notifications.list_for_project("finance")
        assert [notification.channel for notification in sent] == ["ops"] * alerts
        assert sum("failed for good" in notification.message for notification in sent) == int(how == "always")
        # What waits for its success runs once, after the attempt that succeeded.
        assert len(states.list_runs("finance", job_id="report")) == int(status == "SUCCESS")
        if how != "always":
            return
        # The next run is not held back, and is retried once like the first.
        PostgresRunRequestStore(postgres_dsn).enqueue(
            RunRequest("again", "finance", "ledger", "alice", datetime.now(timezone.utc)))
        runs = _settled(states, 2 * attempts, runs=2)
        assert [len(each.attempts) for each in runs] == [2, 2]
        assert len(tally.read_text().splitlines()) == 4
        assert len(notifications.list_for_project("finance")) == 4
    with psycopg.connect(postgres_dsn) as connection:
        assert connection.execute(
            "SELECT count(*) FROM artio_orchestra_bus_messages WHERE topic LIKE '%dead%'").fetchone()[0] == 0


def test_a_run_released_by_a_file_is_retried_on_that_file(postgres_dsn, tmp_path) -> None:
    tally, landing = tmp_path / "tally", tmp_path / "landing"
    landing.mkdir()
    _register(postgres_dsn, tally, "once", RecoveryPolicy(restart=True), watch={
        "watch_path": str(landing), "file_pattern": "*.ctl", "marker": "json"})
    states = PostgresSchedulerStateStore(postgres_dsn)
    with _processes(postgres_dsn):
        (landing / "feed-1.ctl").write_text('{"business_date": "2026-12-23"}')
        deadline = time.monotonic() + 40
        while not (landing / "feed-1.ctl.used").exists() and time.monotonic() < deadline:
            time.sleep(0.1)
        time.sleep(1)
        (run,) = [run for run in states.list_runs("finance", job_id="ledger") if run.ended_at]
        assert (run.status.value, len(run.attempts)) == ("SUCCESS", 2)
        assert run.outputs["param.business_date"] == "2026-12-23"
        assert tally.read_text().splitlines() == ["ran {}".format(landing / "feed-1.ctl")] * 2
