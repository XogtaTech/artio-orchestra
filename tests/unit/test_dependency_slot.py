"""A job that only waits for others runs once per completion of them."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from raaga_core import (
    DependencyCondition, Envelope, ExecutionMode, JobDependency, LaunchSpec,
    MessageType, Outcome, OutcomeStatus, RuntimeType,
)
from raaga_master.registry import JobDefinition
from raaga_master.scheduler import ScheduledJob
from raaga_master.scheduler_loop import SchedulerLoop
from raaga_master.state_store import SQLiteSchedulerStateStore


def _outcome(job_id, at, project="retail"):
    return Outcome(
        envelope=Envelope(message_id=str(uuid4()), correlation_id=str(uuid4()),
                          message_type=MessageType.OUTCOME_FINAL, timestamp=at, source="agent",
                          target="master.outcomes", project_id=project, tenant_id="xogta"),
        job_id=job_id, run_id=str(uuid4()), status=OutcomeStatus.SUCCESS, started_at=at, ended_at=at,
    )


def _scheduled(job_id, deps, watch=None, project="retail"):
    return ScheduledJob(
        tenant_id="xogta", child_airflow_ref="none", environment_name="demo",
        job=JobDefinition(job_id=job_id, name=job_id, project_id=project, job_type="batch",
                          launch_spec=LaunchSpec(runtime_type=RuntimeType.PYTHON, target_environment_ref="demo",
                                                 execution_mode=ExecutionMode.LOCAL_POD, image="x:1")),
        dependencies=tuple(JobDependency(job_id=d, condition=DependencyCondition.SUCCESS) for d in deps),
        local_trigger_details=watch or {},
    )


class _Loop(SchedulerLoop):
    """Only the slot rule is under test; the loop's collaborators are not needed."""
    def __init__(self, states):
        self._states = states


def test_a_dependency_only_job_has_the_upstreams_completion_as_its_slot():
    store = SQLiteSchedulerStateStore()
    loop = _Loop(store)
    now = datetime(2026, 9, 2, 7, 0, tzinfo=timezone.utc)
    scd2 = _scheduled("etl-customer-dim-scd2", ["ingest-customer-profile"])
    # Nothing has run: nothing to run yet, whatever the clock says.
    assert loop._evaluation_slots(scd2, now)[0] == []
    t1 = now - timedelta(minutes=30)
    store.record_outcome(_outcome("ingest-customer-profile", t1))
    assert loop._evaluation_slots(scd2, now)[0] == [t1]
    # The same slot on every later evaluation, so the ledger's claim keeps it to one run...
    assert loop._evaluation_slots(scd2, now + timedelta(hours=3))[0] == [t1]
    # ...until the upstream completes again: a new slot, a new run.
    t2 = now + timedelta(days=1)
    store.record_outcome(_outcome("ingest-customer-profile", t2))
    assert loop._evaluation_slots(scd2, t2 + timedelta(minutes=1))[0] == [t2]
    # Two dependencies: the later completion is the slot; one missing means no slot.
    summary = _scheduled("etl-customer-txn-summary", ["ingest-card-txn", "etl-customer-dim-scd2"])
    assert loop._evaluation_slots(summary, t2)[0] == []
    store.record_outcome(_outcome("ingest-card-txn", t2 + timedelta(minutes=5)))
    store.record_outcome(_outcome("etl-customer-dim-scd2", t2 + timedelta(minutes=2)))
    assert loop._evaluation_slots(summary, t2 + timedelta(minutes=9))[0] == [t2 + timedelta(minutes=5)]
    # The summary ran. The dimension alone being rebuilt is not the day starting
    # again: no slot until the card feed has completed again too.
    store.record_outcome(_outcome("etl-customer-txn-summary", t2 + timedelta(minutes=7)))
    store.record_outcome(_outcome("etl-customer-dim-scd2", t2 + timedelta(hours=20)))
    assert loop._evaluation_slots(summary, t2 + timedelta(hours=21))[0] == []
    store.record_outcome(_outcome("ingest-card-txn", t2 + timedelta(hours=22)))
    assert loop._evaluation_slots(summary, t2 + timedelta(hours=23))[0] == [t2 + timedelta(hours=22)]
    # A watch with dependencies is still evaluated on the clock: the file releases it, not the upstream.
    watch = _scheduled("ingest-card-txn", ["estate-phase-3"], watch={"watch_path": "/landing", "file_pattern": "*.ctl"})
    assert loop._evaluation_slots(watch, now)[0] == [now]
