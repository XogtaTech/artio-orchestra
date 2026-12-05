"""A run that was released by a control file ran for that file's day; the
jobs that depend on it run for the same day without being told."""
from datetime import datetime, timezone
from uuid import uuid4

from artio_orchestra_core import (
    DependencyCondition, Envelope, ExecutionMode, JobDependency, LaunchSpec,
    MessageType, Outcome, OutcomeStatus, RuntimeType,
)
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.scheduler import MasterScheduler, ScheduledJob, SchedulerState
from artio_orchestra_master.state_store import PostgresSchedulerStateStore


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


def test_the_store_keeps_the_outputs_of_the_latest_outcome(postgres_dsn):
    store = PostgresSchedulerStateStore(postgres_dsn)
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
    assert inherited == {"inherited.param.business_date": "2026-09-01", "inherited.param.mode": "full",
                         "inherited.param.records": "500000"}
    # Nothing but param.* crosses (no stdout above).
    # A job whose dependency has not run yet inherits nothing from it.
    assert MasterScheduler.inherited_parameters(
        _scheduled("x", [JobDependency(job_id="never-ran", condition=DependencyCondition.SUCCESS)]), state) == {}


def test_the_control_file_outranks_inherited_parameters(tmp_path):
    """A watch job downstream of an estate job inherits the estate job's
    parameters — which came from yesterday's runs — and the control file that
    releases it today must win."""
    from artio_orchestra_agent.consumer import _parameter_environment
    from artio_orchestra_agent.local_triggers import LocalConditionEvaluator
    from artio_orchestra_core import TriggerContext, TriggerType

    class _Plan:
        def __init__(self, details):
            self.message_id = "m1"; self.project_id = "p"; self.job_id = "ingest-branch"
            self.trigger_context = TriggerContext(trigger_type=TriggerType.FILE_WATCH,
                                                  triggered_at=datetime.now(timezone.utc), scheduled_for=None, details=details)
    landing = tmp_path / "landing"; landing.mkdir()
    (landing / "branch_2026-09-03.ctl").write_text('{"business_date": "2026-09-03"}')
    details = {"watch_path": str(landing), "file_pattern": "branch_*.ctl", "marker": "json", "event": "arrival",
               "inherited.param.business_date": "2026-09-02", "inherited.param.note": "day-2 close"}
    plan = _Plan(details)
    ev = LocalConditionEvaluator()
    assert ev.ready(plan, datetime.now(timezone.utc)) is True
    env = {**_parameter_environment(plan, prefix="inherited.param."), **ev.environment_for(plan), **_parameter_environment(plan)}
    assert env["ARTIO_ORCHESTRA_PARAM_BUSINESS_DATE"] == "2026-09-03"   # the control file's day, not yesterday's
    assert env["ARTIO_ORCHESTRA_PARAM_NOTE"] == "day-2 close"            # inherited where nothing newer says otherwise
    # An explicit request parameter outranks both.
    plan2 = _Plan({**details, "param.business_date": "2026-09-09"})
    ev2 = LocalConditionEvaluator(); assert ev2.ready(plan2, datetime.now(timezone.utc)) is True
    env2 = {**_parameter_environment(plan2, prefix="inherited.param."), **ev2.environment_for(plan2), **_parameter_environment(plan2)}
    assert env2["ARTIO_ORCHESTRA_PARAM_BUSINESS_DATE"] == "2026-09-09"
