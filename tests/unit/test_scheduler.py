from dataclasses import replace
from datetime import date, datetime, timedelta, timezone

import pytest

from artio_orchestra_calendar import BusinessCalendar, CalendarRegistry
from artio_orchestra_core import (
    DependencyCondition,
    ExecutionMode,
    JobDependency,
    LaunchSpec,
    OutcomeStatus,
    RuntimeResources,
    RuntimeType,
    TriggerType,
)
from artio_orchestra_master import (
    EventTrigger,
    JobDefinition,
    MasterScheduler,
    ResourceRequirement,
    ScheduledJob,
    SchedulerState,
    TimeTrigger,
)


class RecordingDispatcher:
    def __init__(self) -> None:
        self.work = []

    def dispatch(self, work, preferred_agent=None):
        self.work.append(work)
        return work


def job(max_concurrent=None) -> JobDefinition:
    return JobDefinition(
        job_id="daily-ledger",
        name="Daily ledger",
        project_id="finance",
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:latest",
            command=["python", "-m", "ledger"],
            resources=RuntimeResources(max_concurrent=max_concurrent),
        ),
        priority=80,
        timeout_seconds=900,
        retries=2,
        extra_attributes=b'{"ledger_date":"2026-07-31"}',
    )


def calendars() -> CalendarRegistry:
    return CalendarRegistry(
        (
            BusinessCalendar(
                calendar_id="us-business-days",
                time_zone="America/New_York",
                holidays=frozenset({date(2026, 7, 30)}),
            ),
        )
    )


def scheduled(**changes) -> ScheduledJob:
    base = ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=job(),
        time_trigger=TimeTrigger(
            time_zone="America/New_York",
            cron="0 9 * * 1-5",
            business_calendar_id="us-business-days",
            nth_business_day=-1,
        ),
    )
    return replace(base, **changes)


def test_time_trigger_combines_cron_timezone_and_business_calendar() -> None:
    dispatcher = RecordingDispatcher()
    scheduler = MasterScheduler(calendars(), dispatcher)
    last_business_day_at_nine = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)

    assert scheduler.evaluate(scheduled(), last_business_day_at_nine, SchedulerState()).ready
    assert not scheduler.evaluate(
        scheduled(), last_business_day_at_nine - timedelta(minutes=1), SchedulerState()
    ).ready
    assert not scheduler.evaluate(
        replace(scheduled(), time_trigger=replace(scheduled().time_trigger, nth_business_day=None)),
        datetime(2026, 7, 30, 13, 0, tzinfo=timezone.utc),
        SchedulerState(),
    ).ready


def test_dependencies_events_resources_and_concurrency_all_gate_readiness() -> None:
    dispatcher = RecordingDispatcher()
    scheduler = MasterScheduler(calendars(), dispatcher)
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    dependency = JobDependency(
        job_id="upstream-ledger",
        project_id="source-finance",
        cross_project=True,
        condition=DependencyCondition.SUCCESS,
        exit_codes=[0],
        lookback_seconds=600,
    )
    candidate = ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=job(max_concurrent=1),
        dependencies=(dependency,),
        event_trigger=EventTrigger("ledger.requested"),
        global_resource=ResourceRequirement("finance-slots", amount=2),
    )

    blocked = scheduler.evaluate(candidate, at, SchedulerState())
    assert set(blocked.reasons) == {
        "dependencies-not-ready",
        "event-not-ready",
        "global-resource-not-ready",
    }

    ready_state = SchedulerState(
        outcomes={("source-finance", "upstream-ledger"): OutcomeStatus.SUCCESS},
        outcome_times={("source-finance", "upstream-ledger"): at - timedelta(minutes=5)},
        exit_codes={("source-finance", "upstream-ledger"): 0},
        events=frozenset({"ledger.requested"}),
        available_resources={"finance-slots": 2},
    )
    assert scheduler.evaluate(candidate, at, ready_state).ready
    assert scheduler.evaluate(
        candidate,
        at,
        replace(ready_state, running_jobs={("finance", "daily-ledger"): 1}),
    ).reasons == ("max-concurrent-reached",)


def test_named_signal_dependency_and_guards() -> None:
    scheduler = MasterScheduler(calendars(), RecordingDispatcher())
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    candidate = ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=job(),
        dependencies=(
            JobDependency(named_token="ledger.ready", condition=DependencyCondition.SUCCESS),
        ),
        earliest_start=at - timedelta(minutes=1),
        latest_start=at + timedelta(minutes=1),
        must_complete_by=at + timedelta(hours=1),
    )

    assert not scheduler.evaluate(candidate, at, SchedulerState()).ready
    assert scheduler.evaluate(
        candidate, at, SchedulerState(signals=frozenset({"ledger.ready"}))
    ).ready
    assert scheduler.evaluate(
        candidate,
        at,
        SchedulerState(project_signals=frozenset({("finance", "ledger.ready")})),
    ).ready
    assert scheduler.evaluate(
        candidate,
        at + timedelta(hours=2),
        SchedulerState(signals=frozenset({"ledger.ready"})),
    ).reasons == ("after-latest-start", "completion-deadline-passed")


def test_schedule_guard_windows_require_coherent_ordering() -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)

    with pytest.raises(ValueError, match="earliest_start cannot be after latest_start"):
        scheduled(earliest_start=at + timedelta(hours=2), latest_start=at)
    with pytest.raises(ValueError, match="earliest_start must be before must_complete_by"):
        scheduled(earliest_start=at, must_complete_by=at)
    with pytest.raises(ValueError, match="latest_start must be before must_complete_by"):
        scheduled(latest_start=at + timedelta(hours=1), must_complete_by=at)


def test_local_file_watch_is_forwarded_without_master_evaluation() -> None:
    dispatcher = RecordingDispatcher()
    scheduler = MasterScheduler(calendars(), dispatcher)
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    candidate = ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=job(),
        local_trigger_details={
            "watch_path": "/landing/ledger",
            "file_pattern": "*.ready",
            "stable_for": "30",
        },
    )

    dispatched = scheduler.dispatch_if_ready(candidate, at, SchedulerState())

    assert dispatched is not None
    assert dispatched.trigger_context.trigger_type is TriggerType.FILE_WATCH
    assert dispatched.trigger_context.details == candidate.local_trigger_details
    assert dispatched.envelope.extra_attributes == candidate.job.extra_attributes
    assert dispatcher.work == [dispatched]
