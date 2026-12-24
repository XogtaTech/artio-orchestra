from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from artio_orchestra_calendar import CalendarRegistry
from artio_orchestra_core import ExecutionMode, LaunchSpec, MisfirePolicy, RuntimeType
from artio_orchestra_core import DependencyCondition, JobDependency, OutcomeStatus
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.scheduler import (
    EventTrigger,
    MasterScheduler,
    ResourceRequirement,
    ScheduledJob,
    SchedulerState,
    TimeTrigger,
)
from artio_orchestra_master.run_requests import RunRequest, PostgresRunRequestStore
from artio_orchestra_master.scheduler_loop import (
    ManualRunProcessor,
    SchedulerLoop,
    PostgresDispatchLedger,
)
from artio_orchestra_master.scheduler_partitions import PostgresSchedulerLeases
from artio_orchestra_master.state_store import PostgresSchedulerStateStore


class Schedules:
    def __init__(self, *items):
        self.items = items

    def scheduled_jobs(self):
        return self.items


class States:
    def __init__(self, state=SchedulerState()):  # noqa: B008 - frozen dataclass, safe shared default
        self.state = state

    def current_state(self):
        return self.state


class Dispatcher:
    def __init__(self, failures=0):
        self.failures = failures
        self.work = []

    def dispatch(self, work, preferred_agent=None):
        if self.failures:
            self.failures -= 1
            raise RuntimeError("Kafka unavailable")
        self.work.append(work)
        return work


def scheduled(cron="0 13 * * *"):
    return ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=JobDefinition(
            job_id="daily-ledger",
            name="Daily ledger",
            project_id="finance",
            job_type="batch",
            launch_spec=LaunchSpec(
                runtime_type=RuntimeType.PYTHON,
                target_environment_ref="finance-prod",
                execution_mode=ExecutionMode.LOCAL_POD,
                image="registry.example/finance:latest",
            ),
        ),
        time_trigger=TimeTrigger(time_zone="UTC", cron=cron),
    )


def loop(dispatcher, ledger, candidate=None):
    return SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher),
        Schedules(candidate or scheduled()),
        States(),
        ledger,
    )


def test_dispatch_slot_survives_ledger_reopen(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 13, 0, 45, tzinfo=timezone.utc)
    first_dispatcher = Dispatcher()
    first_ledger = PostgresDispatchLedger(postgres_dsn)

    assert loop(first_dispatcher, first_ledger).run_once(at).dispatched == 1
    first_ledger.close()

    second_dispatcher = Dispatcher()
    reopened = PostgresDispatchLedger(postgres_dsn)
    result = loop(second_dispatcher, reopened).run_once(at.replace(second=5))

    assert result.evaluated == 1
    assert result.dispatched == 0
    assert second_dispatcher.work == []
    reopened.close()


def test_failed_dispatch_releases_claim_for_retry(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    dispatcher = Dispatcher(failures=1)
    ledger = PostgresDispatchLedger(postgres_dsn)
    scheduler_loop = loop(dispatcher, ledger)

    with pytest.raises(RuntimeError, match="Kafka unavailable"):
        scheduler_loop.run_once(at)

    assert scheduler_loop.run_once(at).dispatched == 1
    assert len(dispatcher.work) == 1


def test_higher_priority_jobs_evaluate_first_within_a_tick(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    ledger = PostgresDispatchLedger(postgres_dsn)

    def priority_job(job_id: str, priority: int):
        base = scheduled()
        job = replace(base.job, job_id=job_id, priority=priority)
        return replace(base, job=job)

    order = []
    dispatcher = Dispatcher()
    original = dispatcher.dispatch

    def tracking(work, preferred_agent=None):
        order.append((work.job_id, work.envelope.project_id))
        return original(work, preferred_agent)

    dispatcher.dispatch = tracking
    # Registration order deliberately runs lowest priority first.
    scheduler_loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher),
        Schedules(
            priority_job("low", 10),
            priority_job("high", 90),
            priority_job("medium", 50),
            priority_job("also-high", 90),
        ),
        States(),
        ledger,
    )

    assert scheduler_loop.run_once(at).dispatched == 4

    evaluated_order = [job_id for job_id, _ in order]
    assert evaluated_order.index("high") < evaluated_order.index("medium")
    assert evaluated_order.index("medium") < evaluated_order.index("low")
    assert evaluated_order.index("also-high") < evaluated_order.index("medium")


def test_sla_deadline_breach_raises_one_notification_per_deadline(postgres_dsn, postgres_schema) -> None:
    from artio_orchestra_master.notifications import PostgresNotificationOutbox
    from artio_orchestra_master.scheduler_loop import NotificationSlaEscalation

    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    outbox = PostgresNotificationOutbox(postgres_dsn)
    escalation = NotificationSlaEscalation(outbox)
    candidate = replace(scheduled(), must_complete_by=at - timedelta(minutes=5))
    states = States(SchedulerState(running_jobs={("finance", "daily-ledger"): 1}))
    scheduler_loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), Dispatcher()),
        Schedules(candidate),
        states,
        PostgresDispatchLedger(postgres_dsn),
        sla_escalation=escalation,
    )

    for _ in range(3):
        scheduler_loop.run_once(at)

    notifications = outbox.list_for_project("finance")
    assert [item.channel for item in notifications] == ["sla"]
    assert "daily-ledger" in notifications[0].subject
    assert notifications[0].status == "PENDING"

    idle = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), Dispatcher()),
        Schedules(candidate),
        States(),
        PostgresDispatchLedger(postgres_schema()),
        sla_escalation=escalation,
    )
    idle.run_once(at)

    assert len(outbox.list_for_project("finance")) == 1


def test_expired_scheduler_claim_is_recovered(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    ledger = PostgresDispatchLedger(postgres_dsn)
    assert ledger.claim("finance", "daily-ledger", at)
    ledger._connection.execute(
        "UPDATE scheduler_dispatches SET claimed_at = %s",
        ((datetime.now(timezone.utc) - timedelta(hours=1)).isoformat(),),
    )
    ledger._connection.commit()

    assert ledger.claim("finance", "daily-ledger", at)


def test_scheduler_coordinator_lease_fences_second_owner_and_recovers_after_expiry(postgres_dsn) -> None:
    first = PostgresSchedulerLeases(postgres_dsn)
    second = PostgresSchedulerLeases(postgres_dsn)
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)

    assert first.balance("scheduler-a", at, ["fallback"], lease_seconds=60).coordinator
    assert second.balance("scheduler-b", at + timedelta(seconds=30), ["fallback"], lease_seconds=60).coordinator is False
    assert second.balance("scheduler-b", at + timedelta(seconds=61), ["fallback"], lease_seconds=60).coordinator
    first.release("scheduler-a")
    second.close()
    first.close()


def test_scheduler_leases_reject_invalid_configuration(postgres_dsn) -> None:
    lease = PostgresSchedulerLeases(postgres_dsn)
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)

    with pytest.raises(ValueError, match="replica_id"):
        lease.balance("", at, ["fallback"])
    with pytest.raises(ValueError, match="timezone-aware"):
        lease.balance("scheduler-a", datetime(2026, 7, 31, 13, 0), ["fallback"])
    with pytest.raises(ValueError, match="lease seconds"):
        lease.balance("scheduler-a", at, ["fallback"], lease_seconds=0)
    lease.close()


def test_scheduled_dispatch_identity_is_stable_across_retries(postgres_schema) -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    first = Dispatcher()
    second = Dispatcher()

    # Two ledgers that share nothing, so the second dispatch is a retry from
    # scratch rather than a slot the first already claimed.
    assert loop(first, PostgresDispatchLedger(postgres_schema())).run_once(at).dispatched == 1
    assert loop(second, PostgresDispatchLedger(postgres_schema())).run_once(at).dispatched == 1

    assert first.work[0].envelope.message_id == second.work[0].envelope.message_id
    assert first.work[0].envelope.correlation_id == second.work[0].envelope.correlation_id


def test_manual_run_retries_with_stable_identity_and_bypasses_trigger_time(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 14, 17, tzinfo=timezone.utc)
    requests = PostgresRunRequestStore(postgres_dsn)
    requests.enqueue(RunRequest("request-1", "finance", "daily-ledger", "alice", at))
    dispatcher = Dispatcher(failures=1)
    schedules = Schedules(scheduled())
    schedules.get = lambda project_id, job_id: schedules.items[0]
    processor = ManualRunProcessor(schedules, requests, dispatcher)

    with pytest.raises(RuntimeError, match="Kafka unavailable"):
        processor.run_once(at)
    assert requests.pending()[0].request_id == "request-1"
    assert processor.run_once(at.replace(second=30)) == 1

    work = dispatcher.work[0]
    assert work.trigger_context.scheduled_for is None
    assert work.trigger_context.details == {
        "trigger_source": "MANUAL",
        "request_id": "request-1",
        "requested_by": "alice",
    }
    assert processor.run_once(at.replace(minute=18)) == 0


def test_manual_run_waits_for_and_reserves_global_resource(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 14, 17, tzinfo=timezone.utc)
    requests = PostgresRunRequestStore(postgres_dsn)
    requests.enqueue(RunRequest("request-1", "finance", "daily-ledger", "alice", at))
    dispatcher = Dispatcher()
    states = PostgresSchedulerStateStore(postgres_dsn)
    candidate = replace(
        scheduled(),
        global_resource=ResourceRequirement("finance-slots", 2),
    )
    schedules = Schedules(candidate)
    schedules.get = lambda project_id, job_id: candidate
    processor = ManualRunProcessor(schedules, requests, dispatcher, states)

    states.set_resource_capacity("finance", "finance-slots", 1)
    assert processor.run_once(at) == 0
    assert requests.pending()[0].request_id == "request-1"

    states.set_resource_capacity("finance", "finance-slots", 2)
    assert processor.run_once(at) == 1
    assert states.current_state().project_resources == {("finance", "finance-slots"): 0}


def test_manual_run_waits_for_successful_job_dependencies(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 14, 17, tzinfo=timezone.utc)
    requests = PostgresRunRequestStore(postgres_dsn)
    requests.enqueue(RunRequest("request-1", "finance", "daily-ledger", "alice", at))
    dispatcher = Dispatcher()
    candidate = replace(
        scheduled(),
        dependencies=(JobDependency(job_id="extract", condition=DependencyCondition.SUCCESS),),
    )
    schedules = Schedules(candidate)
    schedules.get = lambda project_id, job_id: candidate
    states = States()
    processor = ManualRunProcessor(schedules, requests, dispatcher, states)

    assert processor.run_once(at) == 0
    assert requests.pending()[0].request_id == "request-1"
    assert dispatcher.work == []

    states.state = SchedulerState(
        outcomes={("finance", "extract"): OutcomeStatus.SUCCESS},
    )
    assert processor.run_once(at + timedelta(seconds=1)) == 1


def test_manual_run_with_dependencies_fails_closed_without_state_source(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 14, 17, tzinfo=timezone.utc)
    requests = PostgresRunRequestStore(postgres_dsn)
    requests.enqueue(RunRequest("request-1", "finance", "daily-ledger", "alice", at))
    dispatcher = Dispatcher()
    candidate = replace(
        scheduled(),
        dependencies=(JobDependency(job_id="extract", condition=DependencyCondition.SUCCESS),),
    )
    schedules = Schedules(candidate)
    schedules.get = lambda project_id, job_id: candidate

    assert ManualRunProcessor(schedules, requests, dispatcher).run_once(at) == 0
    assert requests.pending()[0].request_id == "request-1"
    assert dispatcher.work == []


def test_blocked_job_is_evaluated_without_claiming_slot(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    dispatcher = Dispatcher()
    ledger = PostgresDispatchLedger(postgres_dsn)
    scheduler_loop = loop(dispatcher, ledger, scheduled(cron="30 13 * * *"))

    assert scheduler_loop.run_once(at).dispatched == 0
    assert scheduler_loop.run_once(at.replace(minute=30)).dispatched == 1


def test_project_event_dispatches_once_then_is_consumed(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    dispatcher = Dispatcher()
    states = PostgresSchedulerStateStore(postgres_dsn)
    states.record_event("finance", "ledger.requested", "request-1", at)
    candidate = ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=scheduled().job,
        event_trigger=EventTrigger("ledger.requested"),
    )
    scheduler_loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher),
        Schedules(candidate),
        states,
        PostgresDispatchLedger(postgres_dsn),
    )

    assert scheduler_loop.run_once(at).dispatched == 1
    assert states.current_state().project_events == frozenset()
    assert scheduler_loop.run_once(at.replace(minute=1)).dispatched == 0


def test_project_event_occurrences_are_consumed_one_per_cycle(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    dispatcher = Dispatcher()
    states = PostgresSchedulerStateStore(postgres_dsn)
    states.record_event("finance", "ledger.requested", "request-1", at.replace(minute=58, hour=12))
    states.record_event("finance", "ledger.requested", "request-2", at.replace(minute=59, hour=12))
    candidate = ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=scheduled().job,
        event_trigger=EventTrigger("ledger.requested"),
    )
    scheduler_loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher),
        Schedules(candidate),
        states,
        PostgresDispatchLedger(postgres_dsn),
    )

    assert scheduler_loop.run_once(at).dispatched == 1
    assert [event[1] for event in states.list_active_events("finance")] == ["request-2"]
    assert scheduler_loop.run_once(at.replace(minute=1)).dispatched == 1
    assert states.list_active_events("finance") == []


def test_failed_resource_dispatch_restores_capacity(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    dispatcher = Dispatcher(failures=1)
    states = PostgresSchedulerStateStore(postgres_dsn)
    states.set_resource_capacity("finance", "finance-slots", 1)
    candidate = ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=scheduled().job,
        global_resource=ResourceRequirement("finance-slots"),
    )
    scheduler_loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher),
        Schedules(candidate),
        states,
        PostgresDispatchLedger(postgres_dsn),
    )

    with pytest.raises(RuntimeError, match="Kafka unavailable"):
        scheduler_loop.run_once(at)

    assert states.current_state().project_resources == {("finance", "finance-slots"): 1}
    assert scheduler_loop.run_once(at).dispatched == 1
    assert states.current_state().project_resources == {("finance", "finance-slots"): 0}


@pytest.mark.parametrize(
    ("policy", "expected_slots"),
    (
        (MisfirePolicy.SKIP, ("13:00", "13:04")),
        (MisfirePolicy.RUN_ONCE, ("13:00", "13:04")),
        (MisfirePolicy.CATCH_UP, ("13:00", "13:01", "13:02", "13:03", "13:04")),
    ),
)
def test_misfire_policy_selects_expected_due_slots(postgres_dsn, policy, expected_slots) -> None:
    first = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    dispatcher = Dispatcher()
    ledger = PostgresDispatchLedger(postgres_dsn)
    candidate = replace(scheduled(cron="* * * * *"), misfire_policy=policy)
    scheduler_loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher),
        Schedules(candidate),
        States(),
        ledger,
        max_catchup_dispatches=2,
    )

    assert scheduler_loop.run_once(first).dispatched == 1
    assert scheduler_loop.run_once(first.replace(minute=4)).dispatched == (
        2 if policy is MisfirePolicy.CATCH_UP else 1
    )
    if policy is MisfirePolicy.CATCH_UP:
        assert scheduler_loop.run_once(first.replace(minute=4)).dispatched == 2

    actual = tuple(
        work.trigger_context.scheduled_for.strftime("%H:%M")
        for work in dispatcher.work
    )
    assert actual == expected_slots


def test_first_observation_does_not_backfill_and_cursor_survives_reopen(postgres_dsn) -> None:
    at = datetime(2026, 7, 31, 13, 4, tzinfo=timezone.utc)
    candidate = replace(
        scheduled(cron="* * * * *"),
        misfire_policy=MisfirePolicy.CATCH_UP,
    )
    dispatcher = Dispatcher()
    ledger = PostgresDispatchLedger(postgres_dsn)

    assert SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher),
        Schedules(candidate),
        States(),
        ledger,
    ).run_once(at).dispatched == 1
    ledger.close()

    reopened = PostgresDispatchLedger(postgres_dsn)
    later = at.replace(minute=6)
    assert SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher),
        Schedules(candidate),
        States(),
        reopened,
    ).run_once(later).dispatched == 2
    assert [work.trigger_context.scheduled_for.minute for work in dispatcher.work] == [4, 5, 6]
    reopened.close()


def test_cron_slot_matching_matches_minute_scan_across_long_window(postgres_dsn) -> None:
    trigger = TimeTrigger(time_zone="Asia/Kolkata", cron="30 9 * * 1-5")
    scheduler_loop = loop(Dispatcher(), PostgresDispatchLedger(postgres_dsn))
    reference = MasterScheduler(CalendarRegistry(), Dispatcher())
    start = datetime(2026, 7, 1, tzinfo=timezone.utc)
    current = datetime(2026, 7, 20, tzinfo=timezone.utc)

    expected = []
    candidate = start
    while candidate <= current:
        if reference.is_time_ready(trigger, candidate):
            expected.append(candidate)
        candidate += timedelta(minutes=1)

    actual = scheduler_loop._matching_slots(trigger, start, current)

    assert [slot.astimezone(timezone.utc) for slot in actual] == expected
    assert len(expected) == 13


def test_cron_slot_matching_honours_calendar_exclusions(postgres_dsn) -> None:
    trigger = TimeTrigger(time_zone="UTC", cron="0 12 * * 1-5")
    scheduler_loop = loop(Dispatcher(), PostgresDispatchLedger(postgres_dsn))
    start = datetime(2026, 7, 27, tzinfo=timezone.utc)
    current = datetime(2026, 7, 31, 23, 59, tzinfo=timezone.utc)

    actual = scheduler_loop._matching_slots(trigger, start, current)

    assert [slot.strftime("%Y-%m-%d %H:%M") for slot in actual] == [
        "2026-07-27 12:00",
        "2026-07-28 12:00",
        "2026-07-29 12:00",
        "2026-07-30 12:00",
        "2026-07-31 12:00",
    ]


def test_disabled_dependent_job_does_not_fire_when_enabled_again(postgres_dsn) -> None:
    """A job that only waits on others keeps the slot of their last
    completion; while the job is disabled that slot is settled as skipped,
    so enabling it later does not run it on what happened meanwhile."""
    base = scheduled()
    dependent = replace(
        base,
        job=replace(base.job, job_id="build", enabled=False),
        time_trigger=None,
        dependencies=(JobDependency(job_id="extract", condition=DependencyCondition.SUCCESS),),
    )
    finished = datetime(2024, 1, 1, 12, 0, tzinfo=timezone.utc)
    state = SchedulerState(
        outcomes={("finance", "extract"): OutcomeStatus.SUCCESS},
        outcome_times={("finance", "extract"): finished},
    )
    dispatcher = Dispatcher()
    ledger = PostgresDispatchLedger(postgres_dsn)
    schedules = Schedules(dependent)
    scheduler_loop = SchedulerLoop(MasterScheduler(CalendarRegistry(), dispatcher), schedules, States(state), ledger)
    # Disabled when the extract finished: the slot is settled, nothing runs.
    assert scheduler_loop.run_once(finished + timedelta(minutes=5)).dispatched == 0
    # Enabled an hour later: still nothing — the extract has not run again.
    schedules.items = (replace(dependent, job=replace(dependent.job, enabled=True)),)
    assert scheduler_loop.run_once(finished + timedelta(hours=1)).dispatched == 0
    assert dispatcher.work == []
    # The extract completes again: now the build runs, once.
    again = finished + timedelta(hours=2)
    scheduler_loop._states = States(
        SchedulerState(
            outcomes={("finance", "extract"): OutcomeStatus.SUCCESS},
            outcome_times={("finance", "extract"): again},
        )
    )
    assert scheduler_loop.run_once(again + timedelta(minutes=1)).dispatched == 1
    assert scheduler_loop.run_once(again + timedelta(minutes=2)).dispatched == 0


def test_manual_run_already_in_the_outbox_is_recorded_not_sent_again(postgres_dsn) -> None:
    # A scheduler that crashed after writing the dispatch, but before marking
    # the request dispatched, finds it in the outbox on the retry. That is the
    # request already dispatched, not an error that should stop the scheduler.
    from artio_orchestra_master.dispatch_outbox import DuplicateDispatchError

    at = datetime(2026, 7, 31, 14, 17, tzinfo=timezone.utc)
    requests = PostgresRunRequestStore(postgres_dsn)
    requests.enqueue(RunRequest("request-1", "finance", "daily-ledger", "alice", at))
    schedules = Schedules(scheduled())
    schedules.get = lambda project_id, job_id: schedules.items[0]

    class AlreadySent:
        def dispatch(self, work, preferred_agent=None):
            raise DuplicateDispatchError(existing=None)

    assert ManualRunProcessor(schedules, requests, AlreadySent()).run_once(at) == 1
    assert requests.pending() == []
    record = requests.list_for_project("finance")[0]
    assert record.status == "DISPATCHED"
    assert record.message_id is not None


def test_a_run_request_for_a_job_that_waits_for_a_file_is_rejected_not_dispatched(postgres_dsn) -> None:
    """A FORCE_DOWNSTREAM action or a compensating job can still ask for one."""
    requests, dispatcher = PostgresRunRequestStore(postgres_dsn), Dispatcher()
    watching = replace(scheduled(), time_trigger=None, local_trigger_details={"watch_path": "/landing"})
    requests.enqueue(RunRequest("r-1", "finance", "daily-ledger", "post-run-action:feed", datetime.now(timezone.utc)))
    schedules = Schedules(watching)
    schedules.get = lambda *_: watching
    ManualRunProcessor(schedules, requests, dispatcher).run_once(datetime.now(timezone.utc))
    assert dispatcher.work == []
    assert [request.status for request in requests.list_for_project("finance")] == ["REJECTED"]
