"""A job that only waits for others runs once per completion of them."""
from datetime import datetime, timedelta, timezone
from uuid import uuid4

from artio_orchestra_core import (
    DependencyCondition, Envelope, ExecutionMode, JobDependency, LaunchSpec,
    MessageType, Outcome, OutcomeStatus, RuntimeType,
)
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.scheduler import ScheduledJob
from artio_orchestra_master.scheduler_loop import SchedulerLoop
from artio_orchestra_master.state_store import PostgresSchedulerStateStore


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


def test_a_dependency_only_job_has_the_upstreams_completion_as_its_slot(postgres_dsn):
    store = PostgresSchedulerStateStore(postgres_dsn)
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


def test_dependencies_that_disagree_on_a_parameter_are_not_one_slot(postgres_dsn):
    """The estate's close waits for both gold tables. The branch performance
    was re-run by hand for yesterday after the close; today the customer
    summary completes first. Both are newer than the close's last run and
    they are not the same day: no slot until the branch performance has
    completed for today too."""
    store = PostgresSchedulerStateStore(postgres_dsn)
    loop = _Loop(store)
    t = datetime(2026, 9, 3, 12, 0, tzinfo=timezone.utc)
    close = _scheduled("estate-phase-5", ["etl-customer-txn-summary", "etl-branch-performance"])

    def done(job_id, at, day):
        o = _outcome(job_id, at)
        # Each feed's control file also says who sent it and why; those are
        # not the day, and two feeds that differ on them are still one day.
        store.record_outcome(Outcome(envelope=o.envelope, job_id=o.job_id, run_id=o.run_id, status=o.status,
                                     started_at=at, ended_at=at,
                                     outputs={"param.business_date": day, "param.sender": job_id,
                                              "param.note": "%s close" % job_id}))

    done("etl-customer-txn-summary", t, "2026-09-03")
    done("etl-branch-performance", t + timedelta(minutes=1), "2026-09-03")
    assert loop._evaluation_slots(close, t + timedelta(minutes=2))[0] == [t + timedelta(minutes=1)]
    store.record_outcome(_outcome("estate-phase-5", t + timedelta(minutes=3)))
    done("etl-branch-performance", t + timedelta(minutes=10), "2026-09-03")      # by hand, for yesterday
    done("etl-customer-txn-summary", t + timedelta(days=1), "2026-09-04")        # today
    assert loop._evaluation_slots(close, t + timedelta(days=1, minutes=1))[0] == []
    done("etl-branch-performance", t + timedelta(days=1, minutes=5), "2026-09-04")
    assert loop._evaluation_slots(close, t + timedelta(days=1, minutes=6))[0] == [t + timedelta(days=1, minutes=5)]


def _running(job_id, at, project="retail"):
    o = _outcome(job_id, at, project)
    from dataclasses import replace
    return replace(o, status=OutcomeStatus.RUNNING, ended_at=None,
                   envelope=replace(o.envelope, message_type=MessageType.OUTCOME_PROGRESS))


def test_a_dependency_that_has_started_again_has_not_finished(postgres_dsn):
    # Day 2: the card feed starts again. Its start is not a completion, and
    # the estate that waits for it must not move on until it has finished.
    store = PostgresSchedulerStateStore(postgres_dsn)
    loop = _Loop(store)
    day1 = datetime(2026, 9, 1, 22, 1, tzinfo=timezone.utc)
    phase4 = _scheduled("estate-phase-4", ["ingest-card-txn"])
    store.record_outcome(_outcome("ingest-card-txn", day1))
    store.record_outcome(_outcome("estate-phase-4", day1 + timedelta(seconds=15)))
    store.record_outcome(_running("ingest-card-txn", day1 + timedelta(minutes=2)))
    assert loop._evaluation_slots(phase4, day1 + timedelta(minutes=3))[0] == []
    done = day1 + timedelta(minutes=2, seconds=30)
    store.record_outcome(_outcome("ingest-card-txn", done))
    assert loop._evaluation_slots(phase4, day1 + timedelta(minutes=4))[0] == [done]


def test_the_slot_is_read_from_the_passs_own_snapshot(postgres_dsn):
    # The pass checks conditions against the state it read when it began. A
    # slot computed from a later read let an outcome that arrived in between
    # make a slot whose SUCCESS condition was checked against the older state.
    store = PostgresSchedulerStateStore(postgres_dsn)
    loop = _Loop(store)
    day1 = datetime(2026, 9, 1, 22, 1, tzinfo=timezone.utc)
    phase4 = _scheduled("estate-phase-4", ["ingest-card-txn"])
    store.record_outcome(_outcome("ingest-card-txn", day1))
    store.record_outcome(_outcome("estate-phase-4", day1 + timedelta(seconds=15)))
    snapshot = store.current_state()          # what the pass began with
    store.record_outcome(_running("ingest-card-txn", day1 + timedelta(minutes=2)))
    # From the pass's snapshot nothing new has completed since phase 4 ran.
    assert loop._evaluation_slots(phase4, day1 + timedelta(minutes=3), snapshot)[0] == []
