import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import psycopg
import pytest

from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    ContractCodec,
    Envelope,
    ExecutionMode,
    JobAction,
    LaunchSpec,
    MessageType,
    Outcome,
    OutcomeStatus,
    RuntimeType,
    TriggerType,
)
from artio_orchestra_agent import DriverResult, OutcomeReporter
from artio_orchestra_kafka import InMemoryBus
from artio_orchestra_master.actions import ForceDownstreamEnqueuer, NotificationEnqueuer, PostRunActionExecutor, RerunDispatcher, PostgresActionExecutionStore
from artio_orchestra_master.dispatch_outbox import DispatchRecord, PostgresDispatchOutbox
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.recovery_policy import RecoveryPolicy
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.run_requests import PostgresRunRequestStore
from artio_orchestra_master.scheduler import EventTrigger, ScheduledJob, build_work_dispatch
from artio_orchestra_master.state_store import PostgresSchedulerStateStore

ROOT = Path(__file__).resolve().parents[2]
AT = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)


def outcome(status: OutcomeStatus = OutcomeStatus.SUCCESS) -> Outcome:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)
    return Outcome(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL,
            timestamp=at,
            source="finance-agent",
            target="master.outcomes",
            project_id="finance",
            tenant_id="xogta",
        ),
        job_id="daily-ledger",
        run_id="run-1",
        status=status,
        started_at=at,
        ended_at=at,
    )


class Schedules:
    def __init__(self, actions, **guards):
        self.actions = actions
        self.guards = guards

    def get(self, project_id, job_id):
        return SimpleNamespace(actions=self.actions, **self.guards)


def rerun_schedule(*actions, policy=RecoveryPolicy()):  # noqa: B008 - frozen dataclass
    return ScheduledJob(
        job=JobDefinition(
            job_id="daily-ledger",
            name="Daily ledger",
            project_id="finance",
            job_type="batch",
            launch_spec=LaunchSpec(
                runtime_type=RuntimeType.PYTHON,
                target_environment_ref="finance-prod",
                execution_mode=ExecutionMode.LOCAL_POD,
                image="ledger:1",
            ),
            recovery_policy=policy,
        ),
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        event_trigger=EventTrigger("finance.ledger.ready"),
        actions=actions,
    )


def test_set_signal_action_is_event_scoped_and_idempotent(postgres_dsn) -> None:
    value = outcome()
    state = PostgresSchedulerStateStore(postgres_dsn)
    executor = PostRunActionExecutor(
        Schedules((
            JobAction(ActionEvent.SUCCESS, ActionType.SET_SIGNAL, {"signal": "ledger.ready"}),
            JobAction(ActionEvent.FAILURE, ActionType.SET_SIGNAL, {"signal": "ledger.failed"}),
        )),
        PostgresActionExecutionStore(postgres_dsn),
        state,
    )

    executor.execute(value)
    executor.execute(value)

    snapshot = state.current_state()
    assert ("finance", "ledger.ready") in snapshot.project_signals
    assert ("finance", "ledger.failed") not in snapshot.project_signals


def test_failed_external_handler_releases_claim_for_retry(postgres_dsn) -> None:
    value = outcome(OutcomeStatus.FAILED)
    calls = []

    def notify(action, result):
        calls.append(result.run_id)
        if len(calls) == 1:
            raise RuntimeError("notification unavailable")

    executor = PostRunActionExecutor(
        Schedules((JobAction(ActionEvent.FAILURE, ActionType.NOTIFY, {"channel": "ops"}),)),
        PostgresActionExecutionStore(postgres_dsn),
        PostgresSchedulerStateStore(postgres_dsn),
        {ActionType.NOTIFY: notify},
    )

    with pytest.raises(RuntimeError, match="unavailable"):
        executor.execute(value)
    executor.execute(value)
    executor.execute(value)

    assert calls == ["run-1", "run-1"]


def test_set_signal_requires_named_signal() -> None:
    with pytest.raises(ValueError, match="requires signal"):
        JobAction(ActionEvent.SUCCESS, ActionType.SET_SIGNAL)


def test_late_and_sla_breach_actions_use_run_timestamps(postgres_dsn) -> None:
    value = outcome()
    at = value.started_at
    state = PostgresSchedulerStateStore(postgres_dsn)
    executor = PostRunActionExecutor(
        Schedules(
            (
                JobAction(ActionEvent.LATE, ActionType.SET_SIGNAL, {"signal": "ledger.late"}),
                JobAction(ActionEvent.SLA_BREACH, ActionType.SET_SIGNAL, {"signal": "ledger.sla"}),
            ),
            latest_start=at - timedelta(minutes=1),
            must_complete_by=at + timedelta(minutes=1),
        ),
        PostgresActionExecutionStore(postgres_dsn),
        state,
    )

    executor.execute(replace(value, ended_at=at + timedelta(minutes=2)))

    assert state.current_state().project_signals >= {
        ("finance", "ledger.late"),
        ("finance", "ledger.sla"),
    }


def reported(work, exit_code=1, **result) -> Outcome:
    """The final outcome a real Agent reports for a dispatch."""
    return OutcomeReporter(
        "finance-agent", InMemoryBus(), ContractCodec(ROOT), tenant_id="xogta",
    ).final(work, work.schedule_instance_id, AT, AT, DriverResult(exit_code=exit_code, **result))


class Retrying:
    """The Master's executor for one job, with what it sends kept."""

    def __init__(self, dsn, *actions, policy=RecoveryPolicy()):  # noqa: B008 - frozen dataclass
        self.sent, self.failures = [], 0
        self.scheduled = rerun_schedule(*actions, policy=policy)
        schedules = SimpleNamespace(get=lambda *_: self.scheduled)
        self.requests, self.notifications = PostgresRunRequestStore(dsn), PostgresNotificationOutbox(dsn)
        self.states, self.outbox = PostgresSchedulerStateStore(dsn), PostgresDispatchOutbox(dsn)
        self.stop_after_sending = False
        executor = PostRunActionExecutor(
            schedules, PostgresActionExecutionStore(dsn), self.states,
            rerun_dispatcher=RerunDispatcher(
                schedules, self, self.outbox, ContractCodec(ROOT), states=self.states),
            downstream_enqueuer=ForceDownstreamEnqueuer(self.requests),
            notification_enqueuer=NotificationEnqueuer(self.notifications))
        self.execute = executor.execute

    def dispatch(self, work):
        if self.failures:
            self.failures -= 1
            raise RuntimeError("the database went away")
        self.outbox.enqueue(DispatchRecord(
            work.envelope.message_id, "finance", "work", "finance", ContractCodec(ROOT).encode(work),
            work.envelope.timestamp))
        self.sent.append(work)
        if self.stop_after_sending:
            raise SystemExit("the Master was stopped")
        return work

    def first_failure(self, details=None, **result):
        """The scheduled attempt's outcome, its dispatch in the outbox like any."""
        work = build_work_dispatch(self.scheduled, AT, TriggerType.EVENT, details)
        self.dispatch(work)
        self.sent.clear()
        return reported(work, **result)

    def slots(self):
        return self.states.inflight("finance", "daily-ledger")

    def alerts(self):
        return [notification.message for notification in self.notifications.list_for_project("finance")]


RERUN = JobAction(ActionEvent.FAILURE, ActionType.RERUN)
RESTART = RecoveryPolicy(restart=True, compensating_job_id="reverse", escalation_channels=("pager",))


@pytest.mark.parametrize("asked_by", (
    {"actions": (RERUN,)}, {"policy": RESTART}, {"actions": (RERUN, RERUN), "policy": RESTART},
))
def test_a_failed_run_is_retried_once_however_it_is_asked_for(postgres_dsn, asked_by) -> None:
    master = Retrying(postgres_dsn, *asked_by.get("actions", ()), policy=asked_by.get("policy", RecoveryPolicy()))
    first = master.first_failure()
    master.execute(first)
    master.execute(first)  # delivered again
    (retry,) = master.sent
    assert (retry.schedule_instance_id, retry.attempt_number) == (first.schedule_instance_id, 1)
    assert retry.parent_attempt_id == first.attempt_id
    assert retry.trigger_context.details == {
        "action_type": "RERUN", "origin_run_id": first.run_id,
        "origin_correlation_id": first.envelope.correlation_id,
    }
    assert master.slots() == 1  # it holds the job's slot

    master.execute(reported(retry))
    assert len(master.sent) == 1


def test_a_retry_interrupted_on_its_way_out_is_sent_under_the_same_id(postgres_dsn) -> None:
    master = Retrying(postgres_dsn, RERUN)
    first = master.first_failure()
    master.failures = 1
    with pytest.raises(RuntimeError):
        master.execute(first)
    assert master.slots() == 0  # nothing was sent, so nothing is held
    master.execute(first)
    # The Master stops after it recorded the dispatch and before it noted that it
    # had, the job is edited, and the outcome is delivered again.
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute("DELETE FROM post_run_action_executions")
    master.scheduled = rerun_schedule(JobAction(ActionEvent.SUCCESS, ActionType.SET_SIGNAL, {"signal": "s"}), RERUN)
    master.execute(first)
    assert len(master.sent) == 1


@pytest.mark.parametrize("missing", ("the attempt number", "the record of the retry"))
def test_either_of_the_two_checks_alone_stops_a_retry_of_a_retry(postgres_dsn, missing) -> None:
    master = Retrying(postgres_dsn, RERUN)
    master.execute(master.first_failure())
    failed_again = reported(master.sent[0])
    if missing == "the attempt number":
        failed_again = replace(failed_again, attempt_number=0, parent_attempt_id=None)
    else:  # as when v1.6.6 had it at its hundredth attempt
        with psycopg.connect(postgres_dsn) as connection:
            connection.execute("DELETE FROM post_run_action_reruns")
        failed_again = replace(failed_again, attempt_number=100)
    master.execute(failed_again)
    assert len(master.sent) == 1


def test_a_run_that_fails_for_good_says_so_and_is_then_compensated_for(postgres_dsn) -> None:
    master = Retrying(postgres_dsn, policy=RESTART)
    first = master.first_failure()
    for _ in range(3):
        master.execute(first)
    (alert,) = master.alerts()
    assert "It is retried once" in alert
    assert master.requests.pending() == []  # not beside the retry
    again = reported(master.sent[0])
    for _ in range(3):
        master.execute(again)
        master.execute(first)
    assert len(master.alerts()) == 2
    assert ["failed for good" in message for message in master.alerts()].count(True) == 1
    assert [request.job_id for request in master.requests.pending()] == ["reverse"]


def test_a_run_that_is_not_retried_or_whose_retry_succeeds_is_alerted_on_once(postgres_dsn) -> None:
    alone = Retrying(postgres_dsn, policy=RecoveryPolicy(escalation_channels=("pager",)))
    alone.execute(alone.first_failure())
    (alert,) = alone.alerts()
    assert "retr" not in alert
    healed = Retrying(postgres_dsn, policy=RESTART)
    healed.execute(healed.first_failure())
    healed.execute(reported(healed.sent[0], exit_code=0))
    assert len(healed.alerts()) == 2  # one of each run


def test_a_retry_has_its_slot_wherever_the_master_stops(postgres_dsn) -> None:
    master = Retrying(postgres_dsn, RERUN)
    first = master.first_failure()
    master.stop_after_sending = True
    with pytest.raises(SystemExit):
        master.execute(first)
    assert (len(master.sent), master.slots()) == (1, 1)
    master.stop_after_sending = False
    master.execute(first)
    assert (len(master.sent), master.slots()) == (1, 1)
    # Delivered once more after the retry has ended, it holds nothing again.
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute("DELETE FROM post_run_action_executions")
    master.states.record_outcome(reported(master.sent[0]))
    assert master.slots() == 0
    master.execute(first)
    assert (len(master.sent), master.slots()) == (1, 0)


def test_a_retry_that_may_have_committed_is_alerted_on_again(postgres_dsn) -> None:
    master = Retrying(postgres_dsn, policy=RESTART)
    master.execute(master.first_failure())
    state = {"artio_orchestra_run_state": {"rows_must_not_be_resent": True}}
    master.execute(reported(master.sent[0], extra_attributes=json.dumps(state).encode()))
    assert sorted("may have committed rows" in alert for alert in master.alerts()) == [False, True]
    assert master.requests.pending() == []


def test_a_retry_carries_what_the_failed_attempts_dispatch_carried(postgres_dsn) -> None:
    carried = {"watch_path": "/landing", "file_pattern": "*.ctl", "param.mode": "full", "event_key": "due"}
    master = Retrying(postgres_dsn, RERUN)
    first = master.first_failure(carried)
    # The schedule is edited before the retry: it is still the retry of that run.
    master.scheduled = replace(master.scheduled, local_trigger_details={"watch_path": "/elsewhere"})
    master.execute(first)
    details = master.sent[0].trigger_context.details
    assert {name: details[name] for name in carried} == carried
    assert details["action_type"] == "RERUN"


def test_a_retry_of_a_dispatch_no_longer_kept_has_the_parameters_the_outcome_names(postgres_dsn) -> None:
    master = Retrying(postgres_dsn, RERUN)
    first = master.first_failure(outputs={"param.business_date": "2026-12-23", "stdout": "..."})
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute("DELETE FROM dispatch_outbox")
    master.execute(first)
    details = master.sent[0].trigger_context.details
    assert details["param.business_date"] == "2026-12-23" and "stdout" not in details


def test_force_downstream_enqueues_one_deterministic_manual_request(postgres_dsn) -> None:
    value = outcome()
    requests = PostgresRunRequestStore(postgres_dsn)
    action = JobAction(
        ActionEvent.SUCCESS,
        ActionType.FORCE_DOWNSTREAM,
        {"job_id": "publish-ledger"},
    )
    executor = PostRunActionExecutor(
        Schedules((action,)),
        PostgresActionExecutionStore(postgres_dsn),
        PostgresSchedulerStateStore(postgres_dsn),
        downstream_enqueuer=ForceDownstreamEnqueuer(requests),
    )

    executor.execute(value)
    executor.execute(value)

    queued = requests.pending()
    assert len(queued) == 1
    assert queued[0].project_id == "finance"
    assert queued[0].job_id == "publish-ledger"
    assert queued[0].requested_by == "post-run-action:daily-ledger"


def test_notify_enqueues_one_deterministic_notification(postgres_dsn) -> None:
    value = outcome(OutcomeStatus.FAILED)
    outbox = PostgresNotificationOutbox(postgres_dsn)
    action = JobAction(ActionEvent.FAILURE, ActionType.NOTIFY, {"channel": "finance-ops"})
    executor = PostRunActionExecutor(
        Schedules((action,)),
        PostgresActionExecutionStore(postgres_dsn),
        PostgresSchedulerStateStore(postgres_dsn),
        notification_enqueuer=NotificationEnqueuer(outbox),
    )

    executor.execute(value)
    executor.execute(value)

    notifications = outbox.list_for_project("finance")
    assert len(notifications) == 1
    assert notifications[0].channel == "finance-ops"
    assert notifications[0].subject == "daily-ledger failed"
    assert notifications[0].message == "Run run-1 ended with FAILED"