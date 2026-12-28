import logging
from dataclasses import replace
from datetime import datetime, timezone
from typing import Optional, Tuple
from uuid import uuid4

from artio_orchestra_core import (
    CancelExecution,
    ContractCodec,
    Envelope,
    MessageType,
    Outcome,
    OutcomeStatus,
    WorkDispatch,
)
from artio_orchestra_kafka import MessageBus, TopicNames
from artio_orchestra_kafka.kafka_bus import MessageTooLarge

from artio_orchestra_identity.own_link import with_egress_proxy_attribute
from artio_orchestra_agent.drivers import DriverResult
from artio_orchestra_agent.governance import GovernanceEvidenceCollector, is_governed, is_repeatable
from artio_orchestra_agent.run_state import (
    COMMITTED_PENDING_EXIT_CODE,
    after_an_earlier_attempt,
    committed_report,
    failed_run,
    run_state,
    started_report,
    without_evidence,
)


LOGGER = logging.getLogger(__name__)

#: What is kept of the end of a job's output, and of anything else it said, in
#: an outcome that Kafka refuses as too large. It says last how it ended.
SHORTENED_BYTES = 32_768


def _not_before(started_at: datetime, ended_at: datetime) -> datetime:
    """The end of an execution, never earlier than its start.

    Both come from this machine's wall clock, which can step backwards between
    them (NTP, a VM resynchronising with its host: WSL does this). An outcome
    ending before it started is refused by the model, and that refusal used to
    stop the Agent, stranding every queued dispatch behind one bad timestamp.
    """
    if ended_at < started_at:
        LOGGER.warning(
            "wall clock stepped back %.3fs during an execution; reporting it as ending when it started",
            (started_at - ended_at).total_seconds(),
        )
        return started_at
    return ended_at


class OutcomeReporter:
    """Publishes an agent's outcomes onto its own tenant's topic.

    ``tenant_id`` is the tenant this agent belongs to, and it is required
    rather than defaulted on purpose: every outcome topic is addressed by
    tenant, so a default would be a silent choice of blast radius made by
    whoever forgot the argument.

    It is also the reason the destination is *not* taken from the message
    being reported on. An outcome carries the job's error text, outputs,
    metrics and dataset references, and addressing it as
    ``TopicNames.outcomes(work.envelope.tenant_id)`` let a field written by
    the message's author decide which tenant received all of that. The
    agent's own tenant is the one fact here that no message can influence.
    """

    def __init__(
        self,
        agent_id: str,
        bus: MessageBus,
        codec: ContractCodec,
        governance: Optional[GovernanceEvidenceCollector] = None,
        *,
        tenant_id: str,
        egress_proxy: Optional[str] = None,
    ) -> None:
        if not tenant_id:
            raise ValueError("an outcome reporter must know its own tenant")
        self._agent_id = agent_id
        self._tenant_id = tenant_id
        self._bus = bus
        self._codec = codec
        self._governance = governance or GovernanceEvidenceCollector()
        # The egress proxy (redacted scheme://host:port) the Agent and its jobs are
        # configured with; recorded on every final outcome.
        self._egress_proxy = egress_proxy

    def progress(self, work: WorkDispatch, run_id: str, started_at: datetime) -> Outcome:
        return self._publish(
            work,
            run_id,
            MessageType.OUTCOME_PROGRESS,
            OutcomeStatus.RUNNING,
            started_at,
            None,
            None,
        )

    def final(self, *arguments, **keywords) -> Outcome:
        """Publish how a run ended (``finished``)."""
        return self.publish(self.finished(*arguments, **keywords))

    def finished(
        self,
        work: WorkDispatch,
        run_id: str,
        started_at: datetime,
        ended_at: datetime,
        result: DriverResult,
        taken_before: bool = False,
    ) -> Outcome:
        """How a run ended, not published yet, so that it can be kept first.
        Its evidence is collected here, once: it is gone from the spool
        afterwards.

        ``taken_before``: an earlier attempt at this dispatch may have
        started its job, and nobody knows how it ended. A governed run that
        fails then says that its rows must not be resent, whatever this
        attempt did."""
        committed, state = committed_pending(result, started_at)
        stopped = result.interrupted or result.exit_code < 0 or result.exit_code > 128
        bundle_can_clear = False
        if not committed and result.exit_code != 0:
            state, bundle_can_clear = _failed_state(work, result, started_at, stopped)
            state = _with_declaration(work, state)
            if state is not None and taken_before:
                state, bundle_can_clear = after_an_earlier_attempt(state, result.guidance), False
        try:
            evidence_attributes = self._governance.collect(
                result.governance_handoff,
                result.extra_attributes,
                committed_pending=committed,
                run_state=state,
                bundle_can_clear=bundle_can_clear,
            )
        except Exception as error:
            if result.governance_handoff is None:
                raise
            # The job is over. To raise here would leave its run RUNNING and
            # deliver the dispatch again, which runs the job again. So the run
            # ends, never as a success, and says why its evidence is missing.
            # Only this Agent's own refusals are quoted: another library's
            # error can carry a URL or a credential.
            reason = str(error) if isinstance(error, ValueError) else type(error).__name__
            committed, state = without_evidence(
                result.exit_code, result.outputs.get("stdout"), result.error, started_at, reason,
            )
            if not committed:
                state = _with_declaration(work, state)
                if taken_before:
                    state = after_an_earlier_attempt(state, result.guidance)
            LOGGER.error(
                "dispatch %s for job %s left no evidence that can be signed: %s",
                work.envelope.message_id, work.job_id, reason,
            )
            evidence_attributes = self._governance.without_evidence(state, result.extra_attributes)
        result = replace(
            result,
            extra_attributes=with_egress_proxy_attribute(evidence_attributes, self._egress_proxy),
            governance_handoff=None,
        )
        if committed:
            status = OutcomeStatus.COMMITTED_PENDING
        elif result.exit_code == 0:
            status = OutcomeStatus.SUCCESS
        else:
            status = OutcomeStatus.FAILED
        return self._outcome(
            work,
            run_id,
            MessageType.OUTCOME_FINAL,
            status,
            started_at,
            ended_at,
            result,
        )

    def skipped(
        self,
        work: WorkDispatch,
        run_id: str,
        started_at: datetime,
        ended_at: datetime,
        reason: str,
    ) -> Outcome:
        """A dispatch that did nothing because its condition never came — a
        file watch that expired. Final, so the schedule moves on, and SKIPPED
        rather than FAILED, because nothing was attempted."""
        result = DriverResult(exit_code=0, error=reason)
        return self._publish(
            work, run_id, MessageType.OUTCOME_FINAL, OutcomeStatus.SKIPPED,
            started_at, ended_at, result,
        )

    def cancelled(
        self,
        command: CancelExecution,
        started_at: datetime,
        ended_at: datetime,
        remark: str = "",
    ) -> Outcome:
        """How a cancelled run ended, not published yet. ``remark``: what is
        not known to be over."""
        ended_at = _not_before(started_at, ended_at)
        return Outcome(
            envelope=Envelope(
                message_id=str(uuid4()),
                correlation_id=command.target_message_id,
                message_type=MessageType.OUTCOME_FINAL,
                timestamp=_utc_now_millis(),
                source=self._agent_id,
                target="master.outcome-consumer",
                project_id=command.project_id,
                tenant_id=self._tenant_id,
            ),
            job_id=command.job_id,
            run_id=command.run_id,
            status=OutcomeStatus.CANCELLED,
            started_at=started_at,
            ended_at=ended_at,
            duration_ms=int((ended_at - started_at).total_seconds() * 1000),
            error="; ".join(part for part in (command.reason, remark) if part) or None,
        )

    def publish(self, outcome: Outcome) -> Outcome:
        topic, project_id = TopicNames.outcomes(self._tenant_id), outcome.envelope.project_id
        try:
            self._bus.publish(topic, project_id, self._codec.encode(outcome))
        except MessageTooLarge:
            # The job's output and its error can be 1 MiB each, which is all
            # that Kafka takes in one message by default. The run has ended,
            # and that must arrive.
            LOGGER.warning(
                "the outcome of dispatch %s for job %s is too large for Kafka: only the end of the job's output "
                "is reported", outcome.envelope.correlation_id, outcome.job_id)
            outcome = replace(
                outcome,
                error=_shortened(outcome.error) if outcome.error else outcome.error,
                outputs={name: _shortened(value) for name, value in outcome.outputs.items()},
            )
            try:
                self._bus.publish(topic, project_id, self._codec.encode(outcome))
            except MessageTooLarge:
                outcome = _without_long_lists(outcome)
                self._bus.publish(topic, project_id, self._codec.encode(outcome))
        return outcome

    def _publish(self, *arguments) -> Outcome:
        return self.publish(self._outcome(*arguments))

    def _outcome(
        self,
        work: WorkDispatch,
        run_id: str,
        message_type: MessageType,
        status: OutcomeStatus,
        started_at: datetime,
        ended_at: Optional[datetime],
        result: Optional[DriverResult],
    ) -> Outcome:
        duration_ms = None
        if ended_at is not None:
            ended_at = _not_before(started_at, ended_at)
            duration_ms = int((ended_at - started_at).total_seconds() * 1000)
        return Outcome(
            envelope=Envelope(
                message_id=str(uuid4()),
                correlation_id=work.envelope.message_id,
                message_type=message_type,
                timestamp=_utc_now_millis(),
                source=self._agent_id,
                target="master.outcome-consumer",
                project_id=work.envelope.project_id,
                tenant_id=self._tenant_id,
                extra_attributes=result.extra_attributes if result else b"",
            ),
            job_id=work.job_id,
            run_id=run_id,
            schedule_instance_id=work.schedule_instance_id,
            attempt_id=work.attempt_id,
            attempt_number=work.attempt_number,
            parent_attempt_id=work.parent_attempt_id,
            status=status,
            started_at=started_at,
            ended_at=ended_at,
            duration_ms=duration_ms,
            exit_code=result.exit_code if result else None,
            error=result.error if result else None,
            metrics=result.metrics if result else {},
            outputs=result.outputs if result else {},
            artifact_refs=result.artifact_refs if result else [],
            produced_datasets=result.produced_datasets if result else [],
            downstream_signals=result.downstream_signals if result else [],
        )


def _shortened(text: str) -> str:
    # In bytes, as Kafka counts: a character can take four.
    encoded = text.encode("utf-8", "replace")
    if len(encoded) <= SHORTENED_BYTES:
        return text
    return "...[artio-orchestra: too large to report in full; the last {} bytes follow]\n{}".format(
        SHORTENED_BYTES, encoded[-SHORTENED_BYTES:].decode("utf-8", "ignore"))


def _without_long_lists(outcome: Outcome) -> Outcome:
    """What of an outcome is for reading only, cut to what fits: the lists of
    artifacts and datasets, and the metrics. Its status, evidence and signals,
    which others act on, stay whole."""
    left, kept = SHORTENED_BYTES, {}
    for name in ("artifact_refs", "produced_datasets"):
        kept[name] = []
        for item in getattr(outcome, name):
            left -= len(item.encode("utf-8", "replace"))
            if left < 0:
                break
            kept[name].append(item)
    dropped = "too large to report in full: {} artifacts, {} datasets and {} metrics are left out".format(
        len(outcome.artifact_refs) - len(kept["artifact_refs"]),
        len(outcome.produced_datasets) - len(kept["produced_datasets"]), len(outcome.metrics))
    return replace(outcome, **kept, metrics={}, outputs={**outcome.outputs, "artio_orchestra_shortened": dropped})


def _with_declaration(work: WorkDispatch, state: Optional[dict]) -> Optional[dict]:
    """What the job declared goes with what became of its run: whether it may
    be run again is for the Master to decide by both."""
    if state is None or not is_governed(work.envelope.extra_attributes):
        return state
    return {**state, "repeatable": is_repeatable(work.envelope.extra_attributes)}


def _failed_state(
    work: WorkDispatch, result: DriverResult, started_at: datetime, stopped: bool
) -> Tuple[Optional[dict], bool]:
    """The run state a failed run goes out with. A governed one always has
    one, because the Master retries by it: it says that its rows may be resent
    only where nothing can have committed. None: the job said nothing of
    rows. With it, whether a bundle that says so is proof as well."""
    stdout = result.outputs.get("stdout")
    if not is_governed(work.envelope.extra_attributes):
        # A job that speaks artio-run's contract is taken at its word, as on
        # exit 3. Any other says nothing about rows: it is retried as
        # configured, which is for jobs that can be repeated.
        if started_report(stdout) is None and committed_report(result.error) is None:
            return None, False
        return failed_run(stopped, stdout, result.error, started_at)
    if result.not_started:
        _, state = without_evidence(
            result.exit_code, None, None, started_at, result.error or "the job was not started")
        return {**state, "rows_must_not_be_resent": False}, False
    if result.governance_handoff is not None:
        return failed_run(stopped, stdout, result.error, started_at)
    # A job elsewhere, or one the Agent lost hold of: what it did is not known here.
    return {**run_state(None), "rows_must_not_be_resent": True, "bundle_received": False}, False


def committed_pending(result: DriverResult, started_at: Optional[datetime] = None):
    """Whether a finished execution committed its data with something left to
    do (artio-run exit 3), and the run state it reported.

    Exit 3 counts only from a job that speaks artio-run's contract: a governed
    dispatch, or one whose stderr carries artio-run's committed-run report.
    Anything else that exits 3 failed. The run state is read only from a file
    this execution wrote, for the run its report names (``run_state``).
    """
    if result.exit_code != COMMITTED_PENDING_EXIT_CODE:
        return False, None
    report = committed_report(result.error)
    if report is None and result.governance_handoff is None:
        return False, None
    return True, run_state(report, started_at)


def _utc_now_millis() -> datetime:
    current = datetime.now(timezone.utc)
    return current.replace(microsecond=(current.microsecond // 1000) * 1000)
