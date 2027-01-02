from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from artio_orchestra_core import ContractCodec, ContractDecodeError, MessageType, Outcome, OutcomeStatus
from artio_orchestra_core.outcome_attributes import storable_outcome
from artio_orchestra_kafka import ConsumerRetryCoordinator, DeadLetterPublisher, MessageBus, TopicNames
from artio_orchestra_master import run_evidence
from artio_orchestra_master.governance import GovernanceEvidenceRejected


@dataclass
class RunState:
    outcomes: List[Outcome] = field(default_factory=list)
    downstream_signals: List[str] = field(default_factory=list)

    @property
    def latest(self) -> Outcome:
        if not self.outcomes:
            raise LookupError("run has no outcomes")
        return self.outcomes[-1]


class OutcomeConsumer:
    def __init__(
        self,
        tenant_id: str,
        bus: MessageBus,
        codec: ContractCodec,
        consumer_group: str = "artio-orchestra-master-outcomes",
        state_sink: Optional[Any] = None,
        action_executor: Optional[Any] = None,
        dead_letter_publisher=None,
        retry_coordinator: Optional[ConsumerRetryCoordinator] = None,
        governance_importer: Optional[Any] = None,
        trend_sink: Optional[Any] = None,
    ) -> None:
        self._topic = TopicNames.outcomes(tenant_id)
        self._bus = bus
        self._codec = codec
        self._consumer_group = consumer_group
        self._state_sink = state_sink
        self._action_executor = action_executor
        self._dead_letters = dead_letter_publisher or DeadLetterPublisher(tenant_id, bus, codec)
        self._retries = retry_coordinator
        self._governance = governance_importer
        self._trends = trend_sink
        self.runs: Dict[str, RunState] = {}

    def process_once(self) -> Optional[Outcome]:
        record = self._bus.poll(self._topic, self._consumer_group)
        if record is None:
            return None
        if self._retries is not None:
            retry = self._retries.prepare(record, self._consumer_group)
            if retry is not None and retry.status == "EXHAUSTED":
                self._give_up(record, self._retries.exhausted_error(retry))
                self._retries.succeeded(record, self._consumer_group)
                return None
        try:
            return self._process_record(record)
        except Exception as error:
            if self._retries is None:
                raise
            retry = self._retries.failed(record, self._consumer_group, error)
            if retry.status != "EXHAUSTED":
                raise
            self._give_up(record, self._retries.exhausted_error(retry))
            self._retries.succeeded(record, self._consumer_group)
            return None

    def _give_up(self, record, error: Exception) -> None:
        """Dead-letter an outcome that failed every attempt. One that carries
        evidence still ends its run."""
        try:
            outcome = storable_outcome(self._codec.decode_outcome(record.value))
        except (ContractDecodeError, ValueError):
            outcome = None
        if outcome is not None and run_evidence.EVIDENCE_KEY in run_evidence.attributes(outcome):
            self._record_rejected(outcome, error)
        self._dead_letters.quarantine(record, self._consumer_group, error)

    def _process_record(self, record) -> Optional[Outcome]:
        try:
            # An Agent of an earlier version sends a NUL that a job printed.
            outcome = storable_outcome(self._codec.decode_outcome(record.value))
            if record.key != outcome.envelope.project_id:
                raise ValueError("outcome project does not match Kafka record key")
        except (ContractDecodeError, ValueError) as error:
            self._dead_letters.quarantine(record, self._consumer_group, error)
            if self._retries is not None:
                self._retries.succeeded(record, self._consumer_group)
            return None
        pending_run = self._committed_pending_run(outcome)
        if pending_run is not None:
            return self._resolve(record, outcome, pending_run)
        bundle = None
        if self._governance is not None:
            try:
                bundle = self._import(outcome)
            except GovernanceEvidenceRejected as error:
                self._record_rejected(outcome, error)
                self._dead_letters.quarantine(record, self._consumer_group, error)
                if self._retries is not None:
                    self._retries.succeeded(record, self._consumer_group)
                return None
        outcome = run_evidence.judged(outcome, bundle)
        recorded = self._record(outcome, bundle)
        return self._after_record(record, outcome, recorded)

    def _record(self, outcome: Outcome, bundle=None) -> bool:
        evidence = run_evidence.summary(outcome, bundle)
        if self._state_sink is None:
            return True
        if evidence is None:
            return self._state_sink.record_outcome(outcome)
        return self._state_sink.record_outcome(outcome, evidence=evidence)

    def _record_rejected(self, outcome: Outcome, reason: Exception) -> None:
        """End the run of an outcome whose evidence is refused.

        The dead letter holds the outcome for whoever fixes the cause; without
        this the run would stay RUNNING, and its job blocked, until then. It
        comes before the dead letter, which acknowledges the outcome. A run
        this dispatch has ended already is left as it is, but for the reason
        when it is still waiting for evidence.
        """
        if outcome.envelope.message_type is not MessageType.OUTCOME_FINAL:
            return
        run = self._run(outcome)
        if (
            run is not None
            and run.correlation_id == outcome.envelope.correlation_id
            and run.status is not OutcomeStatus.RUNNING
        ):
            self._state_sink.record_evidence_rejection(
                outcome.envelope.project_id, outcome.run_id, run.correlation_id, str(reason),
            )
            return
        refused = run_evidence.rejected(outcome, str(reason))
        if self._record(refused):
            if self._trends is not None:
                self._trends.record_outcome(refused)
            if self._action_executor is not None:
                self._action_executor.execute(refused)

    def _run(self, outcome: Outcome):
        """The run an outcome is for, when the state sink has it."""
        get_run = getattr(self._state_sink, "get_run", None)
        if get_run is None:
            return None
        try:
            return get_run(outcome.envelope.project_id, outcome.run_id)
        except KeyError:
            return None

    def _after_record(self, record, outcome: Outcome, recorded: bool) -> Outcome:
        if self._trends is not None:
            self._trends.record_outcome(outcome)
        if self._action_executor is not None:
            self._action_executor.execute(outcome)
        if not recorded:
            self._acknowledge(record)
            return outcome
        correlation_id = outcome.envelope.correlation_id
        state = self.runs.setdefault(correlation_id, RunState())
        state.outcomes.append(outcome)
        for signal in outcome.downstream_signals:
            if signal not in state.downstream_signals:
                state.downstream_signals.append(signal)
        self._acknowledge(record)
        return outcome

    def _import(self, outcome: Outcome):
        importer = getattr(self._governance, "import_outcome_bundle", None)
        if importer is not None:
            return importer(outcome)
        self._governance.import_outcome(outcome)
        return None

    def _committed_pending_run(self, outcome: Outcome):
        """The committed-pending run a SUCCESS outcome resolves, if it is one.

        A run is COMMITTED_PENDING until its evidence is delivered, and the
        only SUCCESS that can arrive for that same dispatch and attempt is the
        one carrying the delivered bundle (POST .../runs/{run_id}/evidence).
        """
        if (
            outcome.status is not OutcomeStatus.SUCCESS
            or outcome.envelope.message_type is not MessageType.OUTCOME_FINAL
        ):
            return None
        run = self._run(outcome)
        if (
            run is None
            or run.status is not OutcomeStatus.COMMITTED_PENDING
            or run.correlation_id != outcome.envelope.correlation_id
            or (run.evidence or {}).get("attempt_id") not in (None, outcome.attempt_id)
        ):
            return None
        return run

    def _resolve(self, record, outcome: Outcome, run) -> Optional[Outcome]:
        """Accept a committed-pending run's delivered evidence, or refuse it.

        The bundle must be this run's (run_evidence.check_bundle_for_run), and
        it is verified and imported exactly as evidence arriving with a run is:
        signed by the key of the Agent that ran the job. Only then does the run
        become SUCCESS, its success actions run and its dependants are free.
        """
        def refuse(reason) -> None:
            # The run waits on, and says why. Not for a bundle that is not its.
            if isinstance(reason, GovernanceEvidenceRejected):
                self._state_sink.record_evidence_rejection(
                    outcome.envelope.project_id, outcome.run_id, run.correlation_id, str(reason),
                )
            self._dead_letters.quarantine(record, self._consumer_group, reason)
            if self._retries is not None:
                self._retries.succeeded(record, self._consumer_group)

        if self._governance is None:
            refuse(GovernanceEvidenceRejected("no evidence importer is configured to verify the bundle"))
            return None
        inline = run_evidence.attributes(outcome).get(run_evidence.EVIDENCE_KEY)
        bundle_value = inline.get("bundle") if isinstance(inline, dict) else None
        # The run's own outcome, replayed after the cause of its refusal was
        # fixed, may name its bundle by URI, as it did the first time.
        replayed = (run.evidence or {}).get("evidence") == run_evidence.EVIDENCE_REJECTED
        try:
            if bundle_value is None and not replayed:
                raise run_evidence.BundleDoesNotBelongToRun(
                    "a committed-pending run takes its evidence as an inline bundle"
                )
            if bundle_value is not None:
                run_evidence.check_bundle_for_run(
                    bundle_value, outcome.envelope.project_id, run.correlation_id, run.evidence,
                )
            bundle = self._import(outcome)
            if bundle is None:
                raise GovernanceEvidenceRejected("the outcome carries no evidence bundle")
        except (GovernanceEvidenceRejected, run_evidence.BundleDoesNotBelongToRun) as error:
            refuse(error)
            return None
        evidence = run_evidence.resolved(run.evidence, outcome, bundle)
        if not self._state_sink.resolve_committed_pending(outcome, evidence):
            refuse(GovernanceEvidenceRejected(
                "run {} is no longer committed-pending on this attempt".format(outcome.run_id)
            ))
            return None
        return self._after_record(record, outcome, True)

    def _acknowledge(self, record) -> None:
        self._bus.acknowledge(record, self._consumer_group)
        if self._retries is not None:
            self._retries.succeeded(record, self._consumer_group)
