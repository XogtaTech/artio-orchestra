from datetime import datetime, timezone
from threading import RLock
from typing import Callable, Mapping
from uuid import NAMESPACE_URL, uuid5

from artio_orchestra_core import ActionEvent, ActionType, JobAction, Outcome, OutcomeStatus
from artio_orchestra_master import run_evidence
from artio_orchestra_master.notifications import Notification
from artio_orchestra_master.run_requests import RunRequest
from artio_orchestra_master.scheduler import build_work_dispatch, scheduled_trigger_type
from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


ActionHandler = Callable[[JobAction, Outcome], None]


class RerunDispatcher:
    def __init__(self, schedules, dispatcher, clock=None) -> None:
        self._schedules = schedules
        self._dispatcher = dispatcher
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def __call__(
        self,
        action: JobAction,
        outcome: Outcome,
        message_id: str,
        correlation_id: str,
    ) -> None:
        scheduled = self._schedules.get(outcome.envelope.project_id, outcome.job_id)
        at = self._clock()
        work = build_work_dispatch(
            scheduled,
            at,
            scheduled_trigger_type(scheduled),
            {
                "action_type": "RERUN",
                "origin_run_id": outcome.run_id,
                "origin_correlation_id": outcome.envelope.correlation_id,
            },
            message_id=message_id,
            correlation_id=correlation_id,
            source="master.post-run-actions",
            schedule_instance_id=outcome.schedule_instance_id,
            attempt_number=outcome.attempt_number + 1,
            parent_attempt_id=outcome.attempt_id,
        )
        self._dispatcher.dispatch(work)


class ForceDownstreamEnqueuer:
    def __init__(self, requests) -> None:
        self._requests = requests

    def __call__(self, action: JobAction, outcome: Outcome, action_index: int) -> None:
        job_id = action.parameters.get("job_id", "").strip()
        if not job_id:
            raise ValueError("FORCE_DOWNSTREAM action requires job_id parameter")
        project_id = outcome.envelope.project_id
        key = "artio-orchestra-force-downstream:{}/{}/{}".format(
            project_id, outcome.envelope.correlation_id, action_index
        )
        self._requests.enqueue(RunRequest(
            str(uuid5(NAMESPACE_URL, key)),
            project_id,
            job_id,
            "post-run-action:{}".format(outcome.job_id),
            outcome.ended_at or outcome.envelope.timestamp,
        ))


class NotificationEnqueuer:
    def __init__(self, outbox) -> None:
        self._outbox = outbox

    def __call__(self, action: JobAction, outcome: Outcome, action_index: int) -> None:
        channel = action.parameters.get("channel", "").strip()
        if not channel:
            raise ValueError("NOTIFY action requires channel parameter")
        key = "artio-orchestra-notification:{}/{}/{}".format(
            outcome.envelope.project_id,
            outcome.envelope.correlation_id,
            action_index,
        )
        body = "Run {} ended with {}".format(outcome.run_id, outcome.status.value)
        evidence_error = (run_evidence.run_state(outcome) or {}).get("evidence_error")
        if evidence_error and outcome.status in (OutcomeStatus.COMMITTED_PENDING, OutcomeStatus.FAILED):
            body += ". Its evidence is not accepted: {}".format(evidence_error[:512])
        if run_evidence.may_have_committed(outcome):
            body += (
                ". It may have committed rows, so nothing was run again. Look in the destination "
                "before you do."
            )
        if outcome.status is OutcomeStatus.COMMITTED_PENDING:
            body += (
                ". Its rows are in the destination: do not run it again or resend them. "
                "Deliver what is pending (artio-run evidence retry, then submit the bundle "
                "to POST /projects/{}/runs/{}/evidence); the run then succeeds."
            ).format(outcome.envelope.project_id, outcome.run_id)
        self._outbox.enqueue(Notification(
            str(uuid5(NAMESPACE_URL, key)),
            outcome.envelope.project_id,
            channel,
            "{} {}".format(outcome.job_id, outcome.status.value.lower().replace("_", " ")),
            body,
            outcome.ended_at or outcome.envelope.timestamp,
        ))


class PostgresActionExecutionStore:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "post-run-actions")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def claim(self, project_id: str, correlation_id: str, action_index: int) -> bool:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT INTO post_run_action_executions (
                    project_id, correlation_id, action_index, status
                ) VALUES (%s, %s, %s, 'CLAIMED')
                ON CONFLICT DO NOTHING
                """,
                (project_id, correlation_id, action_index),
            )
            if cursor.rowcount == 1:
                return True
            row = self._connection.execute(
                """
                SELECT status FROM post_run_action_executions
                WHERE project_id = %s AND correlation_id = %s AND action_index = %s
                """,
                (project_id, correlation_id, action_index),
            ).fetchone()
            return row[0] != "COMPLETED"

    def complete(self, project_id: str, correlation_id: str, action_index: int) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                UPDATE post_run_action_executions SET status = 'COMPLETED'
                WHERE project_id = %s AND correlation_id = %s AND action_index = %s
                """,
                (project_id, correlation_id, action_index),
            )

    def release(self, project_id: str, correlation_id: str, action_index: int) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                DELETE FROM post_run_action_executions
                WHERE project_id = %s AND correlation_id = %s AND action_index = %s
                  AND status = 'CLAIMED'
                """,
                (project_id, correlation_id, action_index),
            )

    def rerun_identity(self, project_id: str, correlation_id: str, action_index: int):
        key = "artio-orchestra-rerun:{}/{}/{}".format(project_id, correlation_id, action_index)
        message_id = str(uuid5(NAMESPACE_URL, key + ":message"))
        rerun_correlation_id = str(uuid5(NAMESPACE_URL, key + ":correlation"))
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO post_run_action_reruns (
                    project_id, correlation_id, action_index,
                    rerun_message_id, rerun_correlation_id
                ) VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (project_id, correlation_id, action_index, message_id, rerun_correlation_id),
            )
            row = self._connection.execute(
                """
                SELECT rerun_message_id, rerun_correlation_id
                FROM post_run_action_reruns
                WHERE project_id = %s AND correlation_id = %s AND action_index = %s
                """,
                (project_id, correlation_id, action_index),
            ).fetchone()
        return row[0], row[1]

    def is_rerun(self, project_id: str, correlation_id: str) -> bool:
        with self._lock:
            return self._connection.execute(
                """
                SELECT 1 FROM post_run_action_reruns
                WHERE project_id = %s AND rerun_correlation_id = %s
                """,
                (project_id, correlation_id),
            ).fetchone() is not None

    def close(self) -> None:
        self._connection.close()


class PostRunActionExecutor:
    def __init__(self, schedules, executions, signals, handlers: Mapping[ActionType, ActionHandler] = None, rerun_dispatcher=None, downstream_enqueuer=None, notification_enqueuer=None) -> None:
        self._schedules = schedules
        self._executions = executions
        self._signals = signals
        self._handlers = dict(handlers or {})
        self._rerun_dispatcher = rerun_dispatcher
        self._downstream_enqueuer = downstream_enqueuer
        self._notification_enqueuer = notification_enqueuer

    def execute(self, outcome: Outcome) -> None:
        try:
            scheduled = self._schedules.get(outcome.envelope.project_id, outcome.job_id)
        except KeyError:
            return
        events = self._events(outcome, scheduled)
        job = getattr(scheduled, "job", None)
        policy = getattr(job, "recovery_policy", None)
        policy_actions = policy.actions_for(outcome) if policy is not None else ()
        actions = tuple(scheduled.actions) + policy_actions
        alert_only = (
            outcome.status is OutcomeStatus.COMMITTED_PENDING or run_evidence.may_have_committed(outcome)
        )
        for index, action in enumerate(actions):
            if action.on not in events:
                continue
            if alert_only and action.action_type is not ActionType.NOTIFY:
                # A committed-pending run is alerted on and nothing else: a
                # rerun or a compensating job would act on rows that are
                # already in the destination (or, for a failed run that was
                # killed, may be), and a signal would release
                # what waits on a run that has not finished.
                continue
            project_id = outcome.envelope.project_id
            correlation_id = outcome.envelope.correlation_id
            if action.action_type is ActionType.RERUN and self._executions.is_rerun(
                project_id, correlation_id
            ):
                continue
            if not self._executions.claim(project_id, correlation_id, index):
                continue
            try:
                self._run(action, outcome, index)
                self._executions.complete(project_id, correlation_id, index)
            except Exception:
                self._executions.release(project_id, correlation_id, index)
                raise

    def _run(self, action: JobAction, outcome: Outcome, action_index: int) -> None:
        if action.action_type is ActionType.SET_SIGNAL:
            signal = action.parameters.get("signal", "").strip()
            if not signal:
                raise ValueError("SET_SIGNAL action requires signal parameter")
            self._signals.record_signal(outcome.envelope.project_id, signal)
            return
        if action.action_type is ActionType.RERUN:
            if self._rerun_dispatcher is None:
                raise ValueError("no rerun dispatcher configured")
            message_id, correlation_id = self._executions.rerun_identity(
                outcome.envelope.project_id,
                outcome.envelope.correlation_id,
                action_index,
            )
            self._rerun_dispatcher(action, outcome, message_id, correlation_id)
            return
        if action.action_type is ActionType.FORCE_DOWNSTREAM:
            if self._downstream_enqueuer is None:
                raise ValueError("no downstream enqueuer configured")
            self._downstream_enqueuer(action, outcome, action_index)
            return
        if action.action_type is ActionType.NOTIFY:
            if self._notification_enqueuer is not None:
                self._notification_enqueuer(action, outcome, action_index)
                return
        try:
            handler = self._handlers[action.action_type]
        except KeyError as error:
            raise ValueError("no handler configured for {}".format(action.action_type.value)) from error
        handler(action, outcome)

    @staticmethod
    def _events(outcome: Outcome, scheduled):
        events = set()
        status = outcome.status
        if status is OutcomeStatus.SUCCESS:
            events.add(ActionEvent.SUCCESS)
        if status is OutcomeStatus.FAILED:
            events.add(ActionEvent.FAILURE)
        if status is OutcomeStatus.COMMITTED_PENDING:
            # The alerts configured for a failure fire, because someone has to
            # deliver what is pending; execute() lets only NOTIFY through.
            events.add(ActionEvent.FAILURE)
        latest_start = getattr(scheduled, "latest_start", None)
        if latest_start and outcome.started_at and outcome.started_at > latest_start:
            events.add(ActionEvent.LATE)
        must_complete_by = getattr(scheduled, "must_complete_by", None)
        if must_complete_by and outcome.ended_at and outcome.ended_at > must_complete_by:
            events.add(ActionEvent.SLA_BREACH)
        return events