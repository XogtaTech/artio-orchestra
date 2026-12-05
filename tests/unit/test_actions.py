from dataclasses import replace
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from uuid import uuid4

import pytest

from artio_orchestra_core import (
    ActionEvent,
    ActionType,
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
from artio_orchestra_master.actions import ForceDownstreamEnqueuer, NotificationEnqueuer, PostRunActionExecutor, RerunDispatcher, PostgresActionExecutionStore
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.run_requests import PostgresRunRequestStore
from artio_orchestra_master.scheduler import EventTrigger, ScheduledJob
from artio_orchestra_master.state_store import PostgresSchedulerStateStore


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


def rerun_schedule(action):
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
        ),
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        event_trigger=EventTrigger("finance.ledger.ready"),
        actions=(action,),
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


def test_rerun_reuses_dispatch_identity_after_failure_and_does_not_recurse(postgres_dsn) -> None:
    action = JobAction(ActionEvent.FAILURE, ActionType.RERUN)
    scheduled = rerun_schedule(action)
    schedules = Schedules((action,))
    schedules.get = lambda project_id, job_id: scheduled
    dispatched = []

    class FlakyDispatcher:
        def dispatch(self, work):
            dispatched.append(work)
            if len(dispatched) == 1:
                raise RuntimeError("publish unavailable")
            return work

    executions = PostgresActionExecutionStore(postgres_dsn)
    executor = PostRunActionExecutor(
        schedules,
        executions,
        PostgresSchedulerStateStore(postgres_dsn),
        rerun_dispatcher=RerunDispatcher(
            schedules,
            FlakyDispatcher(),
            clock=lambda: datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc),
        ),
    )
    original = outcome(OutcomeStatus.FAILED)

    with pytest.raises(RuntimeError, match="publish unavailable"):
        executor.execute(original)
    executor.execute(original)

    assert len(dispatched) == 2
    assert dispatched[0].envelope.message_id == dispatched[1].envelope.message_id
    assert dispatched[0].envelope.correlation_id == dispatched[1].envelope.correlation_id
    assert dispatched[1].trigger_context.trigger_type is TriggerType.EVENT
    assert dispatched[1].trigger_context.details == {
        "action_type": "RERUN",
        "origin_run_id": "run-1",
        "origin_correlation_id": original.envelope.correlation_id,
    }

    rerun_outcome = replace(
        original,
        envelope=replace(
            original.envelope,
            correlation_id=dispatched[1].envelope.correlation_id,
        ),
        run_id="run-2",
    )
    executor.execute(rerun_outcome)

    assert len(dispatched) == 2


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