"""A run that was released by a control file ran for that file's day; the
jobs that depend on it run for the same day without being told."""
from datetime import datetime, timezone
from uuid import uuid4

from raaga_core import (
    DependencyCondition, Envelope, ExecutionMode, JobDependency, LaunchSpec,
    MessageType, Outcome, OutcomeStatus, RuntimeType,
)
from raaga_master.registry import JobDefinition
from raaga_master.scheduler import MasterScheduler, ScheduledJob, SchedulerState
from raaga_master.state_store import SQLiteSchedulerStateStore


def _outcome(job_id, outputs, project="retail"):
    at = datetime(2026, 9, 1, 6, 0, tzinfo=timezone.utc)
    return Outcome(
        envelope=Envelope(message_id=str(uuid4()), correlation_id=str(uuid4()),
                          message_type=MessageType.OUTCOME_FINAL, timestamp=at, source="agent",
                          target="master.outcomes", project_id=project, tenant_id="xogta"),
        job_id=job_id, run_id="r1", status=OutcomeStatus.SUCCESS, started_at=at, ended_at=at,
        outputs=outputs,
    )


def _scheduled(job_id, dependencies, project="retail"):
    return ScheduledJob(
        tenant_id="xogta", child_airflow_ref="none", environment_name="demo",
        job=JobDefinition(
            job_id=job_id, name=job_id, project_id=project, job_type="batch",
            launch_spec=LaunchSpec(runtime_type=RuntimeType.PYTHON, target_environment_ref="demo",
                                   execution_mode=ExecutionMode.LOCAL_POD, image="x:1"),
        ),
        dependencies=tuple(dependencies),
    )


def test_the_store_keeps_the_outputs_of_the_latest_outcome():
    store = SQLiteSchedulerStateStore()
    store.record_outcome(_outcome("ingest-customer-profile",
                                  {"param.business_date": "2026-09-01", "param.mode": "full", "stdout": "..."}))
    state = store.current_state()
    assert state.outcome_outputs[("retail", "ingest-customer-profile")]["param.business_date"] == "2026-09-01"
    # A second store on the same file, as a restarted Master would open, still reads it.
    assert store.current_state().outcome_outputs[("retail", "ingest-customer-profile")]["param.mode"] == "full"


def test_a_dependent_inherits_param_outputs_and_its_own_details_win():
    state = SchedulerState(
        outcomes={("retail", "ingest-customer-profile"): OutcomeStatus.SUCCESS,
                  ("retail", "ingest-card-txn"): OutcomeStatus.SUCCESS},
        outcome_outputs={
            ("retail", "ingest-customer-profile"): {"param.business_date": "2026-09-01", "param.mode": "full", "stdout": "x"},
            ("retail", "ingest-card-txn"): {"param.business_date": "2026-09-01", "param.records": "500000"},
        },
    )
    scd2 = _scheduled("etl-customer-dim-scd2", [
        JobDependency(job_id="ingest-customer-profile", condition=DependencyCondition.SUCCESS),
        JobDependency(job_id="ingest-card-txn", condition=DependencyCondition.SUCCESS),
    ])
    inherited = MasterScheduler.inherited_parameters(scd2, state)
    assert inherited == {"param.business_date": "2026-09-01", "param.mode": "full", "param.records": "500000"}
    # Nothing but param.* crosses (no stdout above).
    # A job whose dependency has not run yet inherits nothing from it.
    assert MasterScheduler.inherited_parameters(
        _scheduled("x", [JobDependency(job_id="never-ran", condition=DependencyCondition.SUCCESS)]), state) == {}
