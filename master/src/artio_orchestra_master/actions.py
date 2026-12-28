from dataclasses import replace
from datetime import datetime, timezone
from threading import RLock
from typing import Callable, Mapping, Optional
from uuid import NAMESPACE_URL, uuid5

from artio_orchestra_core import ActionEvent, ActionType, JobAction, Outcome, OutcomeStatus, WorkDispatch
from artio_orchestra_master import run_evidence
from artio_orchestra_master.dispatch_outbox import DuplicateDispatchError
from artio_orchestra_master.notifications import Notification
from artio_orchestra_master.run_requests import RunRequest
from artio_orchestra_master.scheduler import build_work_dispatch, scheduled_trigger_type
from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


ActionHandler = Callable[[JobAction, Outcome], None]


class RerunDispatcher:
    """Sends a failed run's retry: a new attempt of the same run, released by
    what released the attempt that failed, with the parameters that had."""

    def __init__(self, schedules, dispatcher, outbox, codec, clock=None, states=None) -> None:
        self._schedules = schedules
        self._dispatcher = dispatcher
        self._outbox = outbox
        self._codec = codec
        self._states = states
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def __call__(
        self,
        action: JobAction,
        outcome: Outcome,
        message_id: str,
        correlation_id: str,
    ) -> None:
        project_id = outcome.envelope.project_id
        if self._dispatched(message_id) is not None:
            return  # when this outcome was delivered before; it had its slot by then
        scheduled = self._schedules.get(project_id, outcome.job_id)
        at = self._clock()
        failed = self._dispatched(outcome.envelope.correlation_id)
        if failed is not None:
            trigger = failed.trigger_context
            trigger_type, scheduled_for, details = trigger.trigger_type, trigger.scheduled_for, trigger.details
        else:  # no longer kept: the parameters came back with the outcome
            trigger_type, scheduled_for = scheduled_trigger_type(scheduled), None
            details = {
                **scheduled.local_trigger_details,
                **{name: value for name, value in (outcome.outputs or {}).items() if name.startswith("param.")},
            }
        work = build_work_dispatch(
            scheduled,
            at,
            trigger_type,
            {
                **details,
                "action_type": "RERUN",
                "origin_run_id": outcome.run_id,
                "origin_correlation_id": outcome.envelope.correlation_id,
            },
            scheduled_for=scheduled_for,
            message_id=message_id,
            correlation_id=correlation_id,
            source="master.post-run-actions",
            schedule_instance_id=outcome.schedule_instance_id,
            attempt_number=outcome.attempt_number + 1,
            parent_attempt_id=outcome.attempt_id,
        )
        # It holds the job's concurrency slot, like every other dispatch, and
        # from before it is recorded: were it the other way round, a Master that
        # stopped in between would leave a retry without one, and could not tell
        # afterwards a retry that never had a slot from one that has ended.
        if self._states is not None:
            self._states.record_dispatch(project_id, work.job_id, message_id, at)
        try:
            self._dispatcher.dispatch(work)
        except DuplicateDispatchError:
            return
        except Exception:
            if self._states is not None:
                self._states.forget_dispatch(message_id)
            raise

    def _dispatched(self, message_id: str) -> Optional[WorkDispatch]:
        try:
            return self._codec.decode_dispatch(self._outbox.get(message_id).value)
        except KeyError:
            return None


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


def _with_parameters(outcome: Outcome) -> str:
    """The parameters a run had, as whoever starts it again gives them."""
    parameters = ", ".join(
        "{}={}".format(name[len("param."):], value) for name, value in sorted((outcome.outputs or {}).items())
        if name.startswith("param."))
    return "with this run's parameters ({})".format(parameters[:512]) if parameters else "it had no parameters"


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
        state = run_evidence.run_state(outcome) or {}
        evidence_error = state.get("evidence_error")
        if evidence_error and outcome.status in (OutcomeStatus.COMMITTED_PENDING, OutcomeStatus.FAILED):
            body += ". {}: {}".format(
                "Its evidence is not accepted" if state.get("evidence") == "rejected" else "It left no evidence",
                evidence_error[:512])
        stage = action.parameters.get("stage")
        if stage == "retried":
            body += ". It is retried once"
        elif stage == "final" and outcome.attempt_number > 0:
            body += ". That was its retry: the run has failed for good"
        if run_evidence.may_have_committed(outcome):
            project_id, job_id = outcome.envelope.project_id, outcome.job_id
            body += (
                ". It may have committed rows, so nothing was run again. Make sure that the job no longer runs, "
                "and look in the destination. If the rows are there, there is nothing to send. If they are not, "
                "start the job again on purpose, {}: Run now in the console, or POST /projects/{}/jobs/{}/runs; "
                "for a job that waits for a file, put the file there and touch it: a file that was moved "
                "or copied can have kept its time, and then releases nothing."
            ).format(_with_parameters(outcome), project_id, job_id)
        if outcome.status is OutcomeStatus.COMMITTED_PENDING:
            body += ". Its rows are in the destination: do not run it again or resend them."
            if state.get("guidance"):
                body += " " + state["guidance"][:1024]
            if not state or "evidence" in state["pending"]:
                body += (
                    " Deliver what is pending (artio-run evidence retry, then submit the bundle "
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
        """The message and correlation ids of an outcome's one retry: the same
        however often the outcome is delivered, and whichever action of the
        job asks for it, should the job have been edited in between."""
        key = "artio-orchestra-rerun:{}/{}/{}".format(project_id, correlation_id, action_index)
        message_id = str(uuid5(NAMESPACE_URL, key + ":message"))
        rerun_correlation_id = str(uuid5(NAMESPACE_URL, key + ":correlation"))
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO post_run_action_reruns (
                    project_id, correlation_id, action_index,
                    rerun_message_id, rerun_correlation_id
                )
                SELECT %s, %s, %s, %s, %s
                WHERE NOT EXISTS (
                    SELECT 1 FROM post_run_action_reruns WHERE project_id = %s AND correlation_id = %s
                )
                ON CONFLICT DO NOTHING
                """,
                (project_id, correlation_id, action_index, message_id, rerun_correlation_id,
                 project_id, correlation_id),
            )
            row = self._connection.execute(
                """
                SELECT rerun_message_id, rerun_correlation_id
                FROM post_run_action_reruns
                WHERE project_id = %s AND correlation_id = %s
                ORDER BY action_index LIMIT 1
                """,
                (project_id, correlation_id),
            ).fetchone()
        return row[0], row[1]

    def is_rerun(self, project_id: str, correlation_id: str) -> bool:
        """Whether an outcome is a retry's. An Agent's outcome carries the
        message id of its dispatch as its correlation id."""
        with self._lock:
            return self._connection.execute(
                """
                SELECT 1 FROM post_run_action_reruns
                WHERE project_id = %s AND rerun_message_id = %s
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
        # An Agent before v1.7.0 can say nothing at all of a governed run it lost.
        outcome = run_evidence.judged(
            outcome, job_attributes=getattr(job, "extra_attributes", b""))
        policy = getattr(job, "recovery_policy", None)
        policy_actions = policy.actions_for(outcome) if policy is not None else ()
        actions = tuple(scheduled.actions) + policy_actions
        alert_only = (
            outcome.status is OutcomeStatus.COMMITTED_PENDING or run_evidence.may_have_committed(outcome)
        )
        project_id = outcome.envelope.project_id
        correlation_id = outcome.envelope.correlation_id
        # A run is retried once, whatever asks for it: a RERUN action, the
        # recovery policy, or both. An attempt after the first is the retry.
        # So is one this Master dispatched as such, whatever it calls itself.
        retry = None
        if not alert_only and outcome.attempt_number == 0 and not self._executions.is_rerun(
            project_id, correlation_id
        ):
            retry = next((
                index for index, action in enumerate(actions)
                if action.on in events and action.action_type is ActionType.RERUN
            ), None)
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
            if action.action_type is ActionType.RERUN and index != retry:
                continue
            claim = (project_id, correlation_id, index)
            if action.parameters.get("recovery_policy") == "true":
                if action.action_type is ActionType.FORCE_DOWNSTREAM and retry is not None:
                    # What compensates for a run waits until the run is over.
                    continue
                if action.action_type is ActionType.NOTIFY:
                    # At most two per channel for a run, however often its
                    # outcomes are delivered: that it is retried, and how it
                    # ended if not well. The end of a run is never silent.
                    stage = "attention" if alert_only else "retried" if retry is not None else "final"
                    claim = (project_id, "alert:{}:{}:{}".format(
                        stage, outcome.run_id, action.parameters["channel"]), 0)
                    action = replace(action, parameters={**action.parameters, "stage": stage})
            if not self._executions.claim(*claim):
                continue
            try:
                self._run(action, outcome, index)
                self._executions.complete(*claim)
            except Exception:
                self._executions.release(*claim)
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