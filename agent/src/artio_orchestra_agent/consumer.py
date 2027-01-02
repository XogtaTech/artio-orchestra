import logging
from time import monotonic, time
from types import MappingProxyType
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from typing import Dict, List, Optional, Set, Tuple

from artio_orchestra_core import (
    CancelExecution,
    CapacityClass,
    ContractCodec,
    ContractDecodeError,
    ExecutionMode,
    Outcome,
    OutcomeStatus,
    RuntimeType,
    WorkDispatch,
)
from artio_orchestra_identity.cloud_exchange import ExchangeError
from artio_orchestra_kafka import ConsumerRetryCoordinator, DeadLetterPublisher, MessageBus, TopicNames
from artio_orchestra_kafka.outage import is_outage
from artio_orchestra_kafka.retry import quarantined

from artio_orchestra_agent.drivers import (
    CheckpointingRuntimeDriver,
    DriverRegistry,
    DriverResult,
    JobNotStarted,
    LocalCommandDriver,
    TakenOver,
    ResumableRuntimeDriver,
    RuntimeDriver,
)
from artio_orchestra_agent.execution_lease import ExecutionLease
from artio_orchestra_agent.execution_store import ExecutionRecord, JobJournal
from artio_orchestra_agent.governance import is_governed, is_repeatable
from artio_orchestra_agent.local_process import JobProcess
from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_agent.generic_dag import ExecutionPlan, GenericDagInterpreter
from artio_orchestra_agent.local_triggers import (
    LocalConditionEvaluator,
    WatchExpired,
    WatchUndecided,
    LocalResourceLease,
    LocalResourceManager,
)
from artio_orchestra_agent.reporter import OutcomeReporter
from artio_orchestra_agent.run_state import COMMITTED_PENDING_EXIT_CODE
from artio_orchestra_agent.runtime_credentials import (
    RuntimeCredentialSession,
    RuntimeCredentialSessionFactory,
)


@dataclass(frozen=True)
class ActiveExecution:
    run_id: str
    started_at: datetime
    plan: ExecutionPlan
    resource_lease: Optional[LocalResourceLease]
    credential_session: Optional[RuntimeCredentialSession] = None
    # The dispatch and its Kafka record are retained so a resumable execution can
    # be advanced and acknowledged on a later cycle. A broker does not redeliver
    # an uncommitted record to a live consumer, so the agent must drive its own
    # in-flight work rather than waiting to see the record again.
    work: Optional[WorkDispatch] = None
    record: object = None
    spot_first: bool = False
    fallback_pool: Optional[str] = None
    checkpoint_ref: Optional[str] = None
    # The journal had this dispatch before: an earlier Agent process took it,
    # and may have started its job.
    taken_before: bool = False
    # How it ended, once the job is over: all that is left is to report it.
    finished: Optional[Outcome] = None
    # The Master was told that it runs.
    announced: bool = False


LOGGER = logging.getLogger("artio_orchestra_agent.consumer")

#: How long a run waits for a service that gives it its identity and does not
#: answer, and how often that is asked.
IDENTITY_WAIT_SECONDS = 3600.0
IDENTITY_RETRY_SECONDS = 15.0


class WorkConsumer:
    def __init__(
        self,
        agent_id: str,
        tenant_id: str,
        project_id: str,
        bus: MessageBus,
        codec: ContractCodec,
        driver: RuntimeDriver,
        reporter: OutcomeReporter,
        generic_dag: Optional[GenericDagInterpreter] = None,
        local_conditions: Optional[LocalConditionEvaluator] = None,
        local_resources: Optional[LocalResourceManager] = None,
        driver_registry: Optional[DriverRegistry] = None,
        credential_sessions: Optional[RuntimeCredentialSessionFactory] = None,
        execution_store: Optional[PostgresExecutionStore] = None,
        dead_letter_publisher: Optional[DeadLetterPublisher] = None,
        retry_coordinator: Optional[ConsumerRetryCoordinator] = None,
        lease: Optional[ExecutionLease] = None,
    ) -> None:
        self._agent_id = agent_id
        self._tenant_id = tenant_id
        self._topic = TopicNames.work(tenant_id, project_id)
        self._consumer_group = _work_group(agent_id)
        self._bus = bus
        self._codec = codec
        self._drivers = driver_registry or DriverRegistry.with_local_driver(driver)
        self._generic_dag = generic_dag or GenericDagInterpreter()
        self._local_conditions = local_conditions or LocalConditionEvaluator()
        kept = getattr(execution_store, "watch_arrivals", None)
        if kept is not None and getattr(self._local_conditions, "arrivals", kept) is None:
            self._local_conditions.arrivals = kept(agent_id)
        self._local_resources = local_resources or LocalResourceManager()
        self._credential_sessions = credential_sessions
        self._reporter = reporter
        self._execution_store = execution_store
        self._dead_letters = dead_letter_publisher or DeadLetterPublisher(tenant_id, bus, codec)
        self._retries = retry_coordinator
        self._processed_message_ids: Set[str] = set()
        self._active_executions: Dict[str, ActiveExecution] = {}
        self._waiting: Dict[str, Tuple[WorkDispatch, object]] = {}
        # Read from the bus, and then the database or the broker went away.
        # The bus does not deliver them a second time to a process that lives.
        self._unprocessed: List[object] = []
        # Those of them that another process of this Agent has: they wait for
        # that one, not for a file.
        self._elsewhere: Set[str] = set()
        # Says in the journal that this process lives and has its jobs in hand.
        self._lease = lease
        self._owner = lease.owner if lease is not None else ""
        for each in self._drivers.drivers():
            if execution_store is not None and getattr(each, "journal", execution_store) is None:
                each.journal = JobJournal(execution_store, self._owner)
        self._stopping = False
        # Since when a lease of another process is seen to have run out.
        self._run_out: Dict[str, float] = {}
        # Whose identity the service that gives it could not be asked for, since
        # when, and when to ask again.
        self._identity_away: Dict[str, Tuple[float, float]] = {}
        # When to look for cancellations that another replica was given.
        self._look_again = 0.0
        # When it was last said that a job is in other hands.
        self._said: Dict[str, float] = {}

    def stop_taking(self) -> None:
        """Start nothing from here on. What runs goes on, and is reported.
        Only sets flags: a signal handler calls it."""
        self._stopping = True
        for driver in self._drivers.drivers():
            hold = getattr(driver, "hold_launches", None)
            if hold is not None:
                hold()

    def local_jobs(self) -> List[str]:
        """The dispatches whose job runs on this host, started by this process."""
        return [
            message_id for driver in self._drivers.drivers() for message_id in getattr(driver, "running", list)()
            if message_id in self._active_executions
        ]

    def unreported(self) -> List[str]:
        """The dispatches whose job is over and whose outcome is not out."""
        return [message_id for message_id, active in self._active_executions.items() if active.finished is not None]

    def in_hand(self) -> int:
        return len(self._active_executions) + len(self._waiting)

    @property
    def watch_arrivals(self):
        return getattr(self._local_conditions, "arrivals", None)

    def tend(self) -> None:
        """While the database or the broker is away: see how the local jobs
        do, and keep what became of those that ended. Nothing is started, and
        neither is asked for anything."""
        for driver in self._drivers.drivers():
            look_at = getattr(driver, "look_at", None)
            for message_id in (driver.running() if look_at is not None else ()):
                active = self._active_executions.get(message_id)
                if active is None or active.work is None or active.finished is not None:
                    continue
                result = look_at(message_id)
                if result is not None:
                    self._conclude(active.work, active, result)
        self._stay_in_group()

    def resume(self, seconds: float = 0.0) -> None:
        """After an outage: hold on to what is still this process's. What
        another has taken since is the first thing looked for. ``seconds``:
        for how long nothing was looked at."""
        self._local_conditions.paused(seconds)
        # Whoever had these could renew its lease as little as this could.
        self._run_out.clear()
        if self._execution_store is not None and self._lease is not None:
            self._execution_store.renew(self._owner, self._lease.seconds)
        self._look_again = 0.0
        go_on = getattr(self._bus, "go_on", None)
        if go_on is not None:
            go_on(self._topic, self._consumer_group)

    def end_local_jobs(self, reason: str) -> None:
        """End the jobs that run on this host, and report how each ended."""
        failure = None
        for driver in self._drivers.drivers():
            interrupt = getattr(driver, "interrupt", None)
            for message_id, result in (interrupt(reason) if interrupt is not None else {}).items():
                active = self._active_executions.get(message_id)
                if active is None or active.work is None:
                    continue
                try:
                    self._finalize(active.record, active.work, active, result)
                except Exception as error:  # noqa: BLE001 - the others are to be reported too
                    failure = error
        if failure is not None:
            raise failure

    def process_once(self) -> Optional[Outcome]:
        outcome = self._take_left_cancellations() or self._advance_active_executions()
        if outcome is not None:
            return outcome
        if self._stopping:
            self._stay_in_group()
            return None
        for message_id, (work, record) in list(self._waiting.items()):
            try:
                outcome = self._start_or_wait(work, record)
            except Exception as error:
                if is_outage(error) and message_id not in self._active_executions:
                    self._waiting[message_id] = (work, record)
                raise
            if outcome is not None:
                return outcome
            if message_id in self._active_executions:
                return None
        record = self._unprocessed[0] if self._unprocessed else self._bus.poll(self._topic, self._consumer_group)
        if record is None:
            return None
        LOGGER.debug("polled record offset %s", getattr(record, "offset", "?"))
        try:
            outcome = self._take(record)
        except Exception as error:
            held = [active.record for active in self._active_executions.values()]
            held += [waiting for _, waiting in self._waiting.values()]
            if not is_outage(error) or any(each is record for each in held):
                self._processed(record)
            elif not any(each is record for each in self._unprocessed):
                self._unprocessed.append(record)
            raise
        self._processed(record)
        return outcome

    def _processed(self, record) -> None:
        self._unprocessed = [each for each in self._unprocessed if each is not record]

    def _take(self, record) -> Optional[Outcome]:
        if self._retries is not None:
            retry = self._retries.prepare(record, self._consumer_group)
            if self._stopping:
                return None  # told to stop while it waited: the next process has it
            if retry is not None and retry.status == "EXHAUSTED":
                self._quarantine(record, self._retries.exhausted_error(retry))
                return None
        try:
            return self._process_record(record)
        except Exception as error:
            # An outage is no fault of the record's, and no attempt at it.
            if self._retries is None or is_outage(error):
                raise
            retry = self._retries.failed(record, self._consumer_group, error)
            if retry.status != "EXHAUSTED":
                raise
            self._quarantine(record, self._retries.exhausted_error(retry))
            return None

    def _quarantine(self, record, error: Exception) -> None:
        self._dead_letters.quarantine(record, self._consumer_group, error)
        if self._retries is not None:
            quarantined(self._retries, record, self._consumer_group)

    def _take_left_cancellations(self) -> Optional[Outcome]:
        """End here what another replica was told to cancel, has reported as
        over, or has taken for lost: its job must not go on loading."""
        if self._execution_store is None or not self._active_executions or monotonic() < self._look_again:
            return None
        self._look_again = monotonic() + 1.0
        outcome = None
        for message_id, goes_on, command in self._execution_store.ended_elsewhere(
            list(self._active_executions), self._owner
        ):
            if command is not None:
                outcome = self.cancel_execution(self._codec.decode_cancellation(command)) or outcome
                continue
            active = self._active_executions[message_id]
            if active.finished is None:
                LOGGER.warning("dispatch %s is over, or is another replica's by now: its job is ended here", message_id)
                if active.plan.runtime_type in LocalCommandDriver.SUPPORTED_RUNTIMES:
                    driver = self._drivers.resolve(active.plan.runtime_type)
                    getattr(driver, "let_go", driver.cancel)(message_id)
            elif goes_on:
                continue  # how it ended is known here, and goes out first
            if goes_on:
                self._let_go(active.work, active.record)
                continue
            self._acknowledge(active.record)
            self._release_active(message_id)
            self._processed_message_ids.add(message_id)
        return outcome

    def _stay_in_group(self) -> None:
        """Without a new dispatch: a Kafka consumer that is not polled is put
        out of its group, and could not commit what is finished here."""
        hold = getattr(self._bus, "hold", None)
        if hold is not None:
            hold(self._topic, self._consumer_group)

    def _process_record(self, record) -> Optional[Outcome]:
        try:
            work = self._codec.decode_dispatch(record.value)
            if record.key != work.envelope.project_id:
                raise ValueError("dispatch project does not match Kafka record key")
            mine = self._is_mine(work)
        except (ContractDecodeError, ValueError) as error:
            self._quarantine(record, error)
            return None
        if not mine:
            LOGGER.debug("dispatch %s is for Agent %s", work.envelope.message_id, work.envelope.target)
            self._acknowledge(record)
            return None
        if work.envelope.message_id in self._waiting:
            # Redelivered by the bus while its local condition is still being
            # watched here: keep the newer record for the acknowledgement and
            # carry on waiting.
            self._waiting[work.envelope.message_id] = (work, record)
            return None
        return self._start_or_wait(work, record)

    def _in_other_hands(self, work: WorkDispatch, persisted: ExecutionRecord) -> bool:
        """Whether another process of this Agent is still at work on a
        dispatch: another replica, or a job whose Agent process has ended and
        that runs on by itself. It is held here until that is over."""
        message_id = work.envelope.message_id
        if self._lease is not None and persisted.owner != self._lease.owner:
            if persisted.owner and not persisted.lease_over:
                self._run_out.pop(message_id, None)
                self._say(message_id, "another process of this Agent has dispatch %s for job %s in hand", work)
                return True
            since = self._run_out.setdefault(message_id, monotonic())
            if persisted.owner and monotonic() - since < self._lease.patience_seconds:
                return True
            if not self._execution_store.claim(message_id, self._lease.owner, self._lease.seconds):
                return True
            self._run_out.pop(message_id, None)
        process = JobProcess.from_text(persisted.local_job)
        if process is not None and process.runs():
            late = work.timeout_seconds is not None and time() - process.at >= work.timeout_seconds
            if (late or persisted.cancellation is not None) and process.end():
                LOGGER.warning("the job that dispatch %s left behind, %s, is ended: %s", message_id, process,
                               "it is past its time limit" if late else "it was cancelled")
                return False
            self._say(message_id, "the Agent process that started dispatch %s for job %s has ended and the job "
                      "still runs, as {}: waiting for its end".format(process), work)
            return True
        self._said.pop(message_id, None)
        return False

    def _say(self, message_id: str, message: str, work: WorkDispatch) -> None:
        """At first, and then once a minute."""
        if monotonic() - self._said.get(message_id, float("-inf")) >= 60:
            self._said[message_id] = monotonic()
            LOGGER.warning(message, message_id, work.job_id)

    def _journals_launches(self, runtime_type) -> bool:
        try:
            return getattr(self._drivers.resolve(runtime_type), "journals_launches", False)
        except JobNotStarted:
            return True  # nothing will start it here

    def _already_watching(self, work: WorkDispatch) -> Optional[str]:
        for message_id, (other, _) in self._waiting.items():
            if message_id == work.envelope.message_id or message_id in self._elsewhere:
                continue
            if other.envelope.project_id == work.envelope.project_id and other.job_id == work.job_id:
                return message_id
        return None

    def _start_or_wait(self, work: WorkDispatch, record) -> Optional[Outcome]:
        """Run the dispatch, or hold it here until its local condition is met.

        A dispatch whose condition is not met — a file watch with no file yet
        — is kept in memory and re-evaluated every cycle, rather than left on
        the bus to be redelivered when its lease expires: a watch checked once
        per lease is not a watch. The record is not acknowledged until the run
        starts, so an Agent that dies while waiting leaves the dispatch to the
        next one.
        """
        persisted = (
            self._execution_store.find(work.envelope.message_id)
            if self._execution_store is not None
            else None
        )
        if persisted is not None and persisted.status == "COMPLETED":
            self._waiting.pop(work.envelope.message_id, None)
            self._elsewhere.discard(work.envelope.message_id)
            self._acknowledge(record)
            return None
        if work.envelope.message_id in self._processed_message_ids:
            self._acknowledge(record)
            return None

        if persisted is not None and persisted.final_outcome is not None:
            # Its job is over and only its outcome was never published: by an
            # earlier Agent process, or by this one.
            LOGGER.info("reporting how dispatch %s for job %s ended; it is not run again",
                        work.envelope.message_id, work.job_id)
            return self._report(record, self._codec.decode_outcome(persisted.final_outcome))

        active = self._active_executions.get(work.envelope.message_id)
        if active is not None and active.finished is not None:
            return self._report(record, active.finished)
        started_before = persisted is not None and persisted.may_have_started
        if active is None:
            if self._stopping:
                return None  # not acknowledged: the next process has it
            if monotonic() < self._identity_away.get(work.envelope.message_id, (0.0, 0.0))[1]:
                return None
            started_at = _utc_now_millis()
            if persisted is not None:
                if self._in_other_hands(work, persisted):
                    return self._wait_for_another(work, record)
                self._elsewhere.discard(work.envelope.message_id)
                if persisted.cancellation is not None:
                    return self._report(record, self._reporter.cancelled(
                        self._codec.decode_cancellation(persisted.cancellation), persisted.started_at,
                        _utc_now_millis(), _cancelled_unseen(persisted),
                    ))
                if _is_lost(work, persisted):
                    return self._never_started(
                        record, work, started_at, _lost(persisted), taken_before=True)
            try:
                plan = self._generic_dag.interpret(work)
            except ValueError as error:
                return self._never_started(
                    record, work, started_at, _NOT_STARTED.format(error), taken_before=started_before)
            requested_resources = plan.resources
            if persisted is not None and persisted.resume_pool is not None:
                plan = replace(
                    plan,
                    resources=replace(
                        plan.resources,
                        pool=persisted.resume_pool,
                        capacity_class=CapacityClass.STANDARD,
                        fallback_pool=None,
                    ),
                )
            try:
                try:
                    ready = self._local_conditions.ready(plan, started_at)
                except (ValueError, PermissionError) as error:
                    # A watch with a setting missing or malformed, or on a
                    # directory the Agent may not read.
                    return self._never_started(
                        record, work, started_at, _NOT_STARTED.format(error), taken_before=started_before)
                if not ready:
                    if work.envelope.message_id in self._waiting:
                        return None  # still waiting; checked again next cycle
                    LOGGER.info("holding dispatch %s for job %s until its condition is met (%s)",
                                work.envelope.message_id, work.job_id, plan.trigger_context.trigger_type.value)
                    duplicate = self._already_watching(work)
                    if duplicate is not None and started_before:
                        return self._never_started(
                            record, work, started_at, _EXPIRED.format(
                                "already watching for this job in dispatch {}".format(duplicate)),
                            taken_before=True)
                    if duplicate is not None:
                        # One watcher per job: a second dispatch of a job this
                        # Agent is already holding for the same condition
                        # would only be released by the same arrival. It is
                        # SKIPPED now rather than left to expire.
                        LOGGER.info("skipping dispatch %s: already watching job %s in dispatch %s",
                                    work.envelope.message_id, work.job_id, duplicate)
                        outcome = self._reporter.skipped(
                            work, work.schedule_instance_id, started_at, _utc_now_millis(),
                            "already watching for this job in dispatch {}".format(duplicate),
                        )
                        self._processed_message_ids.add(work.envelope.message_id)
                        self._acknowledge(record)
                        return outcome
                    # Held here, silently: the Master counts the dispatch as
                    # in flight from the moment it sent it, and a watcher is
                    # not a run — reporting it RUNNING would make it the
                    # job's latest outcome and stall every dependent.
                    self._waiting[work.envelope.message_id] = (work, record)
                    return None
            except WatchUndecided as undecided:
                return self._never_started(
                    record, work, started_at, str(undecided), taken_before=True, guidance=str(undecided))
            except WatchExpired as expired:
                if started_before:
                    # Its file came once and released it, so it is no watch
                    # that nothing came of: the job may have run.
                    return self._never_started(
                        record, work, started_at, _EXPIRED.format(expired), taken_before=True)
                LOGGER.info("dispatch %s for job %s expired: %s", work.envelope.message_id, work.job_id, expired)
                self._waiting.pop(work.envelope.message_id, None)
                outcome = self._reporter.skipped(
                    work, work.schedule_instance_id, started_at, _utc_now_millis(), str(expired)
                )
                self._processed_message_ids.add(work.envelope.message_id)
                self._acknowledge(record)
                return outcome
            self._waiting.pop(work.envelope.message_id, None)
            # Precedence, lowest first: what upstream runs had (inherited),
            # what the control file that released this run says, and what
            # the schedule or the request said for this run itself.
            event_environment = {
                **_parameter_environment(plan, prefix="inherited.param."),
                **self._local_conditions.environment_for(plan),
                **_parameter_environment(plan),
            }
            LOGGER.info("starting dispatch %s for job %s%s", work.envelope.message_id, work.job_id,
                        (" released by " + event_environment["ARTIO_ORCHESTRA_WATCH_FILES"]) if event_environment.get("ARTIO_ORCHESTRA_WATCH_FILES") else "")
            if event_environment:
                plan = replace(
                    plan,
                    environment=MappingProxyType({**plan.environment, **event_environment}),
                )
            lease = self._local_resources.acquire(plan)
            if lease is None:
                # Held like a dispatch whose condition is not met: Kafka does
                # not deliver it again while this Agent holds the partition.
                self._waiting[work.envelope.message_id] = (work, record)
                return None
            plan = self._plan_for_lease(plan, lease)
            run_id = work.schedule_instance_id
            if self._execution_store is not None:
                try:
                    persisted = self._execution_store.start(
                        work.envelope.message_id,
                        run_id,
                        plan.runtime_type,
                        started_at,
                        selected_pool=lease.pool,
                        schedule_instance_id=work.schedule_instance_id,
                        attempt_id=work.attempt_id,
                        attempt_number=work.attempt_number,
                        parent_attempt_id=work.parent_attempt_id,
                        held=self._journals_launches(plan.runtime_type),
                        owner=self._owner,
                        lease_seconds=self._lease.seconds if self._lease is not None else None,
                    )
                except Exception:
                    self._local_resources.release(lease)
                    raise
                if persisted.owner != self._owner:
                    # Another replica took it since the journal was read.
                    self._local_resources.release(lease)
                    return self._wait_for_another(work, record)
            credential_session = None
            try:
                if self._credential_sessions is not None:
                    credential_session = self._credential_sessions.open(plan)
                if credential_session is not None:
                    plan = credential_session.plan
            except (ValueError, ExchangeError, ConnectionError, TimeoutError) as refused:
                self._local_resources.release(lease)
                unavailable = getattr(refused, "unavailable", isinstance(refused, OSError))
                if unavailable and self._wait_for_identity(work, record, refused):
                    return None
                # A refused identity (a token for another run, one already
                # delivered, an expired one, an exchange this Agent cannot
                # make) fails this run; the Agent goes on serving the rest.
                return self._never_started(
                    record, work, started_at, _REFUSED.format(refused), taken_before=started_before)
            except Exception:
                self._local_resources.release(lease)
                if self._execution_store is not None:
                    self._execution_store.give_back(work.envelope.message_id, self._owner)
                raise
            if self._execution_store is not None:
                run_id = persisted.run_id
                started_at = persisted.started_at
                if persisted.resume_pool is not None and lease.pool is not None:
                    try:
                        persisted = self._execution_store.mark_resumed(
                            work.envelope.message_id, lease.pool
                        )
                    except Exception:
                        self._local_resources.release(lease)
                        if credential_session is not None:
                            credential_session.close()
                        raise
            active = ActiveExecution(
                run_id=run_id,
                started_at=started_at,
                plan=plan,
                resource_lease=lease,
                credential_session=credential_session,
                work=work,
                record=record,
                spot_first=(
                    requested_resources.capacity_class is CapacityClass.SPOT_FIRST
                    and lease.pool == requested_resources.pool
                ),
                fallback_pool=requested_resources.fallback_pool,
                checkpoint_ref=(persisted.checkpoint_ref if persisted is not None else None),
                taken_before=started_before,
            )
            self._active_executions[work.envelope.message_id] = active
        driver = None
        try:
            active = self._announce(work, active)
            driver = self._drivers.resolve(active.plan.runtime_type)
            result = self._drive(driver, active)
        except JobNotStarted as error:
            return self._finalize(record, work, active, self._not_started(work, active, error))
        except TakenOver:
            return self._let_go(work, record)
        except Exception as error:
            if is_outage(error):
                raise  # it stays in hand, as far as it had got
            try:
                if isinstance(driver, ResumableRuntimeDriver):
                    driver.cancel(work.envelope.message_id)
            finally:
                self._release_active(work.envelope.message_id)
            raise
        if result is None:
            return None
        if result.preemption is not None:
            return self._handle_preemption(record, work, active, driver, result)
        return self._finalize(record, work, active, result)

    def _announce(self, work: WorkDispatch, active: ActiveExecution) -> ActiveExecution:
        if not active.announced:
            self._reporter.progress(work, active.run_id, active.started_at)
            active = self._active_executions[work.envelope.message_id] = replace(active, announced=True)
        return active

    def _finalize(self, record, work: WorkDispatch, active: ActiveExecution, result) -> Outcome:
        return self._report(record, self._conclude(work, active, result))

    def _conclude(self, work: WorkDispatch, active: ActiveExecution, result) -> Outcome:
        """How a run ended, kept here until it is reported."""
        ended_at = _utc_now_millis()
        # The parameters the run had — a control file's fields, the console's
        # name=value — go out with the outcome as param.<name>, so a job that
        # depends on this one runs for the same day without being told.
        ran_with = {
            "param." + key[len("ARTIO_ORCHESTRA_PARAM_"):].lower(): value
            for key, value in active.plan.environment.items()
            if key.startswith("ARTIO_ORCHESTRA_PARAM_")
        }
        if ran_with:
            result = replace(result, outputs={**ran_with, **dict(result.outputs or {})})
        expired_at = getattr(active.credential_session, "expires_at", None)
        if result.exit_code not in (0, COMMITTED_PENDING_EXIT_CODE) and expired_at is not None and expired_at <= ended_at:
            result = replace(result, error="{}\n{}".format(
                result.error or "", _OUTLIVED.format(expired_at.isoformat(timespec="seconds"))).lstrip("\n"))
        outcome = self._reporter.finished(
            work,
            active.run_id,
            active.started_at,
            ended_at,
            result,
            taken_before=active.taken_before,
        )
        self._active_executions[work.envelope.message_id] = replace(active, finished=outcome)
        if outcome.status in (OutcomeStatus.SUCCESS, OutcomeStatus.COMMITTED_PENDING):
            # The control file that released the run is marked used. A run
            # whose rows committed has used it too, whatever is still
            # pending: left unmarked, the file would release the same window
            # again and the rows would be sent twice. That is why it comes
            # first: an Agent that stops here leaves no file to do so.
            try:
                for used in self._local_conditions.consumed(active.plan):
                    LOGGER.info("dispatch %s for job %s: control file marked used: %s",
                                work.envelope.message_id, work.job_id, used)
            except OSError as exc:
                LOGGER.warning("dispatch %s for job %s: control file not marked used: %s",
                               work.envelope.message_id, work.job_id, exc)
        return outcome

    def _report(self, record, outcome: Outcome) -> Optional[Outcome]:
        """Report how a dispatch ended, whose job is over or was never started.

        The outcome goes to the journal before it is published. If publishing
        fails, or the Agent stops first, whoever has the dispatch next finds
        it there and publishes it, and does not run the job again.
        """
        message_id = outcome.envelope.correlation_id
        kept = b""
        done = message_id in self._processed_message_ids  # all but the acknowledgement
        if self._execution_store is not None and not done:
            encoded = self._codec.encode(outcome)
            kept = self._execution_store.finish(message_id, encoded)
            if kept is None:
                # The run is over for everybody: cancelled by another replica,
                # or taken for lost. A second end would be acted on as well.
                LOGGER.warning("dispatch %s for job %s had ended before; that it ended as %s here is not reported",
                               message_id, outcome.job_id, outcome.status.value)
            elif kept != encoded:
                outcome = self._codec.decode_outcome(kept)
        if kept is not None and not done:
            self._reporter.publish(outcome)
            if self._execution_store is not None:
                self._execution_store.complete(message_id, outcome.ended_at or _utc_now_millis())
        self._processed_message_ids.add(message_id)
        if record is not None:
            self._acknowledge(record)
        self._release_active(message_id)
        self._waiting.pop(message_id, None)
        self._elsewhere.discard(message_id)
        self._identity_away.pop(message_id, None)
        return outcome if kept is not None else None

    def _let_go(self, work: WorkDispatch, record) -> None:
        """Leave a dispatch to the process that has it now. It is held here,
        not acknowledged, until that one is done with it, or gone."""
        LOGGER.info("dispatch %s for job %s is another process's of this Agent", work.envelope.message_id, work.job_id)
        self._release_active(work.envelope.message_id)
        return self._wait_for_another(work, record)

    def _wait_for_another(self, work: WorkDispatch, record) -> None:
        self._waiting[work.envelope.message_id] = (work, record)
        self._elsewhere.add(work.envelope.message_id)
        return None

    def _wait_for_identity(self, work: WorkDispatch, record, error: Exception) -> bool:
        """Hold a run whose identity could not be had because the service that
        gives it does not answer. The others go on: they may need another, or
        none. False once that has taken an hour."""
        message_id, now = work.envelope.message_id, monotonic()
        since, _ = self._identity_away.get(message_id, (now, 0.0))
        if now - since >= IDENTITY_WAIT_SECONDS:
            return False
        self._identity_away[message_id] = (since, now + IDENTITY_RETRY_SECONDS)
        self._say(message_id, "the identity for dispatch %s of job %s cannot be had now ({}); it is asked for "
                  "again".format(str(error).replace("%", "%%")), work)
        if self._execution_store is not None:
            self._execution_store.give_back(message_id, self._owner)
        self._wait_for_another(work, record)
        return True

    def _not_started(self, work: WorkDispatch, active: ActiveExecution, error: JobNotStarted) -> DriverResult:
        """How a run ends whose job the driver could not start."""
        if self._execution_store is not None:
            persisted = self._execution_store.find(work.envelope.message_id)
            if persisted is not None and persisted.remote_handle is not None:
                # It did start, in an Agent that could: it is still under way.
                raise error
        LOGGER.warning("dispatch %s for job %s could not be started: %s",
                       work.envelope.message_id, work.job_id, error)
        return _never_ran(_NOT_STARTED.format(error))

    def _never_started(
        self, record, work: WorkDispatch, started_at: datetime, reason: str,
        run_id: Optional[str] = None, taken_before: bool = False, guidance: str = "",
    ) -> Outcome:
        """Fail one run before a driver had it: a refused identity, a dispatch
        that says nothing the Agent can run. Reported FAILED with the reason,
        journalled, and its dispatch acknowledged."""
        LOGGER.warning("dispatch %s for job %s failed: %s", work.envelope.message_id, work.job_id, reason)
        run_id = run_id or work.schedule_instance_id
        if self._execution_store is not None:
            persisted = self._execution_store.find(work.envelope.message_id)
            if persisted is None:
                persisted = self._execution_store.start(
                    work.envelope.message_id, run_id, work.launch_spec.runtime_type, started_at, held=True,
                    schedule_instance_id=work.schedule_instance_id, attempt_id=work.attempt_id,
                    attempt_number=work.attempt_number, parent_attempt_id=work.parent_attempt_id,
                    owner=self._owner, lease_seconds=self._lease.seconds if self._lease is not None else None,
                )
            if persisted.owner != self._owner:
                return self._let_go(work, record)  # another replica has it, and will say how it ends
            run_id, started_at = persisted.run_id, persisted.started_at
        # What the run was to run with, for whoever starts it again.
        parameters = {
            name: value for name, value in work.trigger_context.details.items() if name.startswith("param.")
        }
        return self._report(record, self._reporter.finished(
            work, run_id, started_at, _utc_now_millis(), replace(_never_ran(reason), outputs=parameters, guidance=guidance),
            taken_before=taken_before,
        ))

    def _advance_active_executions(self) -> Optional[Outcome]:
        """Drive already-started resumable executions to completion.

        Deferred work reports progress and then returns ``None`` until the
        runtime finishes. The record that started it is never redelivered by a
        broker while the consumer holds its partition, so the agent advances
        each in-flight execution itself on every cycle.
        """
        for message_id, pending in list(self._active_executions.items()):
            if pending.work is None or pending.record is None:
                continue
            active = pending
            if active.finished is not None:
                return self._report(active.record, active.finished)
            if active.resource_lease is None and self._stopping:
                continue
            if active.resource_lease is None:
                try:
                    active = self._activate_pending_fallback(message_id, active)
                except (ValueError, ExchangeError) as refused:
                    # The fallback could not be given the run's identity:
                    # the run fails, the Agent goes on.
                    return self._finalize(
                        pending.record, pending.work, pending, _never_ran(_REFUSED.format(refused)))
                if active is None:
                    continue
            try:
                driver = self._drivers.resolve(active.plan.runtime_type)
            except JobNotStarted as error:
                return self._finalize(
                    active.record, active.work, active, self._not_started(active.work, active, error))
            if (
                not isinstance(driver, ResumableRuntimeDriver)
                and active.checkpoint_ref is None
            ):
                continue
            try:
                active = self._announce(active.work, active)
                result = self._drive(driver, active)
            except JobNotStarted as error:
                # One held back until another job ended starts here.
                return self._finalize(
                    active.record, active.work, active, self._not_started(active.work, active, error))
            except TakenOver:
                self._let_go(active.work, active.record)
                continue
            except Exception as error:
                if is_outage(error):
                    raise  # it stays in hand, as far as it had got
                try:
                    driver.cancel(message_id)
                finally:
                    self._release_active(message_id)
                raise
            if result is None:
                continue
            if result.preemption is not None:
                return self._handle_preemption(
                    active.record, active.work, active, driver, result
                )
            return self._finalize(active.record, active.work, active, result)
        return None

    @staticmethod
    def _drive(driver, active: ActiveExecution):
        if active.checkpoint_ref is not None:
            if not isinstance(driver, CheckpointingRuntimeDriver):
                raise ValueError("runtime produced a checkpoint but cannot resume it")
            return driver.resume(active.plan, active.checkpoint_ref)
        if isinstance(driver, ResumableRuntimeDriver):
            return driver.advance(active.plan)
        return driver.execute(active.plan)

    def _handle_preemption(self, record, work, active, driver, result) -> None:
        if not active.spot_first or active.fallback_pool is None:
            raise ValueError("preemption is valid only for an active SPOT_FIRST pool")
        checkpoint_ref = result.preemption.checkpoint_ref
        if (
            checkpoint_ref is None
            and active.plan.resources.checkpoint_enabled
            and isinstance(driver, CheckpointingRuntimeDriver)
        ):
            checkpoint_ref = driver.checkpoint(active.plan)
        if self._execution_store is not None:
            self._execution_store.record_preemption(
                work.envelope.message_id,
                result.preemption.reason,
                active.fallback_pool,
                checkpoint_ref,
            )
        fallback_plan = replace(
            active.plan,
            resources=replace(
                active.plan.resources,
                pool=active.fallback_pool,
                capacity_class=CapacityClass.STANDARD,
                fallback_pool=None,
            ),
        )
        self._release_active(work.envelope.message_id)
        self._active_executions[work.envelope.message_id] = replace(
            active,
            plan=fallback_plan,
            resource_lease=None,
            credential_session=None,
            spot_first=False,
            fallback_pool=None,
            checkpoint_ref=checkpoint_ref,
            taken_before=True,  # the job ran until its machine was taken away, and may have committed
        )
        return None

    def _activate_pending_fallback(
        self, message_id: str, active: ActiveExecution
    ) -> Optional[ActiveExecution]:
        lease = self._local_resources.acquire(active.plan)
        if lease is None:
            return None
        plan = self._plan_for_lease(active.plan, lease)
        credential_session = None
        try:
            if self._credential_sessions is not None:
                credential_session = self._credential_sessions.open(plan)
            if credential_session is not None:
                plan = credential_session.plan
            if self._execution_store is not None and lease.pool is not None:
                self._execution_store.mark_resumed(message_id, lease.pool)
        except Exception:
            self._local_resources.release(lease)
            if credential_session is not None:
                credential_session.close()
            raise
        resumed = replace(
            active,
            plan=plan,
            resource_lease=lease,
            credential_session=credential_session,
        )
        self._active_executions[message_id] = resumed
        return resumed

    @staticmethod
    def _plan_for_lease(
        plan: ExecutionPlan, lease: LocalResourceLease
    ) -> ExecutionPlan:
        if lease.pool is None:
            return plan
        return replace(
            plan,
            resources=replace(
                plan.resources,
                pool=lease.pool,
                capacity_class=CapacityClass.STANDARD,
                fallback_pool=None,
            ),
        )

    def _acknowledge(self, record) -> None:
        # The bus comes last: until it has this, all of it can be done again.
        if self._retries is not None:
            self._retries.succeeded(record, self._consumer_group)
        self._bus.acknowledge(record, self._consumer_group)

    def _release_active(self, message_id: str) -> None:
        active = self._active_executions.pop(message_id, None)
        if active is not None:
            try:
                if active.credential_session is not None:
                    active.credential_session.close()
            finally:
                if active.resource_lease is not None:
                    self._local_resources.release(active.resource_lease)

    def cancel_execution(self, command: CancelExecution) -> Optional[Outcome]:
        if self._execution_store is None:
            raise RuntimeError("cancellation requires a durable execution store")
        execution = self._execution_store.find(command.target_message_id)
        if execution is None:
            raise KeyError("unknown execution")
        if execution.status == "COMPLETED":
            return None
        if execution.run_id != command.run_id:
            raise ValueError("cancellation run does not match execution")
        active = self._active_executions.get(command.target_message_id)
        # Done with. Left in hand, its record would hold back every later commit.
        record = active.record if active is not None else self._waiting.get(command.target_message_id, (None, None))[1]
        ended = active.finished if active is not None else None
        if execution.final_outcome is not None:
            ended = self._codec.decode_outcome(execution.final_outcome)
        if ended is not None:
            return self._report(record, ended)  # it was over before it could be cancelled
        # Whatever it was doing when it was ended.
        remarks = [_LOOK_FIRST] if execution.may_have_started or execution.remote_handle is not None else []
        if active is None and execution.runtime_type in LocalCommandDriver.SUPPORTED_RUNTIMES:
            return self._cancel_elsewhere(record, command, execution)
        driver = self._drivers.resolve(execution.runtime_type)
        if not isinstance(driver, ResumableRuntimeDriver):
            raise ValueError("active runtime does not support external cancellation")
        result = driver.ended(command.target_message_id) if hasattr(driver, "ended") else None
        if result is not None:
            return self._finalize(record, active.work, active, result)  # it was over before it could be cancelled
        try:
            driver.cancel(command.target_message_id)
        except Exception as error:  # noqa: BLE001 - whatever a service answers, a person's word ends the run
            if execution.runtime_type in LocalCommandDriver.SUPPORTED_RUNTIMES:
                LOGGER.error("dispatch %s is cancelled and its job cannot be ended yet: %s",
                             command.target_message_id, type(error).__name__)
                self._execution_store.request_cancellation(command.target_message_id, self._codec.encode(command))
                return None
            LOGGER.warning("the service did not cancel the execution of dispatch %s: %s",
                           command.target_message_id, type(error).__name__)
            remarks.insert(
                0, "the service did not cancel it ({}): it may still be running there".format(type(error).__name__))
        outcome = self._reporter.cancelled(command, execution.started_at, _utc_now_millis(), "; ".join(remarks))
        if active is not None:
            self._active_executions[command.target_message_id] = replace(active, finished=outcome)
        return self._report(record, outcome)

    def _cancel_elsewhere(self, record, command: CancelExecution, execution: ExecutionRecord) -> Optional[Outcome]:
        """Cancel a local job that this process does not have."""
        message_id = command.target_message_id
        if execution.owner not in ("", self._owner) and not execution.lease_over and self._execution_store.request_cancellation(
            message_id, self._codec.encode(command)
        ):
            # Another replica has it. That one takes the cancellation from the
            # journal and reports it when the job is gone.
            LOGGER.info("the cancellation of dispatch %s is left for the process that has its job", message_id)
            return None
        # Its process is gone or unknown. What it left behind here is ended.
        process = JobProcess.from_text(execution.local_job)
        if process is not None and process.runs() and not process.end() and (
            self._execution_store.request_cancellation(message_id, self._codec.encode(command))
        ):
            LOGGER.error("dispatch %s is cancelled and what it left behind, %s, cannot be ended yet", message_id, process)
            return None
        return self._report(record, self._reporter.cancelled(
            command, execution.started_at, _utc_now_millis(),
            _cancelled_unseen(execution),
        ))

    def _is_mine(self, work: WorkDispatch) -> bool:
        """Whether this dispatch is ours to run. The only way to a run is
        through here.

        A dispatch for another Agent of the project is that Agent's: every
        Agent of a project reads the project's topic, each in a group of its
        own. It is neither run nor an error. One that no Agent will ever take
        is an error: its target was never resolved, or is a name nobody has
        polled this topic under. A bus that cannot tell (Kafka) is not asked.

        The tenant check is here because the topic name is not a sufficient
        answer on its own. Tenant is the outermost isolation boundary in
        Artio Orchestra — every topic begins with it, and two customers sharing a bus
        are kept apart by nothing else — yet no tenant id is ever
        authenticated: a ``Principal`` carries a subject, projects and roles,
        and the tenant travels as an ordinary field written by whoever
        composed the message.

        So a dispatch arriving here has satisfied the topic name and nothing
        more, and the two checks that existed — the record key against the
        project, the target against this agent id — both pass for a message
        that names a foreign tenant. Running it would start a job with this
        agent's credentials, inside this agent's network, on another
        customer's say-so.

        ``CancellationConsumer`` has always made this check. It was missing
        on the one path that does not stop a job but starts one.
        """
        if work.envelope.tenant_id != self._tenant_id:
            raise ValueError(
                "dispatch belongs to tenant {!r}, not {!r}".format(
                    work.envelope.tenant_id, self._tenant_id
                )
            )
        target = work.envelope.target
        if target == self._agent_id:
            return True
        has_group = getattr(self._bus, "has_group", None)
        if target == UNRESOLVED_TARGET or (
            has_group is not None and not has_group(self._topic, _work_group(target))
        ):
            raise ValueError("work targets {}, which no Agent of this project is".format(target))
        return False


_NOT_STARTED = "the job could not be started: {}"
_REFUSED = "the run's identity was refused: {}"
_OUTLIVED = (
    "[artio-orchestra: the run's token or cloud credentials had expired at {}, before its job failed. They are not "
    "renewed while a job runs: what it asked of a vault or a cloud after that was refused]"
)
_EXPIRED = "an earlier Agent process had started this run, and how it ended is not known; not started again: {}"


#: Services that run a job again when it is submitted again: they do not look
#: at the id that comes with it. The others know it, or are asked for it first.
_SUBMITTED_ONCE_ONLY = {
    RuntimeType.LAMBDA, RuntimeType.CLOUD_FUNCTION, RuntimeType.AZURE_FUNCTIONS, RuntimeType.AZURE_SYNAPSE,
}
_LOOK_FIRST = "its job had been started and may have committed rows: look in the destination before Run now"


def _is_lost(work: WorkDispatch, persisted: ExecutionRecord) -> bool:
    """Whether a job may have been started by a process that is gone,
    and running it again could send its rows twice.

    A person decides then. Not so for a job that declares that it can be
    repeated, or that is not governed: it is run again, as is one that is
    known not to have been started, or that goes on elsewhere after its
    machine was taken away."""
    local = work.launch_spec.execution_mode is ExecutionMode.LOCAL_POD
    return (
        (local or (work.launch_spec.runtime_type in _SUBMITTED_ONCE_ONLY and persisted.remote_handle is None))
        and persisted.may_have_started
        and persisted.resume_pool is None
        and is_governed(work.envelope.extra_attributes)
        and not is_repeatable(work.envelope.extra_attributes)
    )


def _cancelled_unseen(persisted: ExecutionRecord) -> str:
    return "{}; {}".format(_whether_it_runs(persisted), _LOOK_FIRST) if persisted.may_have_started else ""


def _whether_it_runs(persisted: ExecutionRecord) -> str:
    process = JobProcess.from_text(persisted.local_job)
    if process is None:
        return "it is not known whether it still runs"
    if process.runs() is None:
        return "it may still be running, as {}".format(process)
    return "it no longer runs"


def _lost(persisted: ExecutionRecord) -> str:
    return (
        "the Agent lost hold of this run's job, which it had started, before it knew how the job ended; "
        "{}. It was not started again".format(_whether_it_runs(persisted))
    )


def _never_ran(reason: str) -> DriverResult:
    """The result of a job this Agent never started.

    Nothing of it ran, so nothing can have committed and the Master retries it
    as configured, unless an earlier attempt had the dispatch: that one may
    have started the job (``taken_before``).
    """
    return DriverResult(exit_code=1, error=reason, not_started=True)


# What the Master's scheduler writes before the dispatcher picks the Agent.
UNRESOLVED_TARGET = "unresolved"


def _work_group(agent_id: str) -> str:
    return "artio-orchestra-agent-{}".format(agent_id)


def _utc_now_millis() -> datetime:
    current = datetime.now(timezone.utc)
    return current.replace(microsecond=(current.microsecond // 1000) * 1000)


def _parameter_environment(plan: ExecutionPlan, prefix: str = "param.") -> Dict[str, str]:
    """Run parameters, as the job sees them: ARTIO_ORCHESTRA_PARAM_<NAME>. The prefix
    picks the run's own (param.) or the inherited ones (inherited.param.)."""
    out: Dict[str, str] = {}
    for key, value in plan.trigger_context.details.items():
        if key.startswith(prefix):
            name = "".join(ch if ch.isalnum() else "_" for ch in key[len(prefix):]).upper()
            out["ARTIO_ORCHESTRA_PARAM_" + name] = value
    return out
