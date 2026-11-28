from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional

from artio_orchestra_core import ContractCodec, ContractDecodeError, Outcome
from artio_orchestra_kafka import ConsumerRetryCoordinator, DeadLetterPublisher, MessageBus, TopicNames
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
                self._dead_letters.quarantine(
                    record,
                    self._consumer_group,
                    self._retries.exhausted_error(retry),
                )
                return None
        try:
            return self._process_record(record)
        except Exception as error:
            if self._retries is None:
                raise
            retry = self._retries.failed(record, self._consumer_group, error)
            if retry.status != "EXHAUSTED":
                raise
            self._dead_letters.quarantine(
                record,
                self._consumer_group,
                self._retries.exhausted_error(retry),
            )
            return None

    def _process_record(self, record) -> Optional[Outcome]:
        try:
            outcome = self._codec.decode_outcome(record.value)
            if record.key != outcome.envelope.project_id:
                raise ValueError("outcome project does not match Kafka record key")
        except (ContractDecodeError, ValueError) as error:
            self._dead_letters.quarantine(record, self._consumer_group, error)
            if self._retries is not None:
                self._retries.succeeded(record, self._consumer_group)
            return None
        if self._governance is not None:
            try:
                self._governance.import_outcome(outcome)
            except GovernanceEvidenceRejected as error:
                self._dead_letters.quarantine(record, self._consumer_group, error)
                if self._retries is not None:
                    self._retries.succeeded(record, self._consumer_group)
                return None
        recorded = self._state_sink is None or self._state_sink.record_outcome(outcome)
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

    def _acknowledge(self, record) -> None:
        self._bus.acknowledge(record, self._consumer_group)
        if self._retries is not None:
            self._retries.succeeded(record, self._consumer_group)
