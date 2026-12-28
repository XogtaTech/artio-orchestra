from typing import Optional

from artio_orchestra_core import CancelExecution, ContractCodec, ContractDecodeError, Outcome
from artio_orchestra_kafka import ConsumerRetryCoordinator, DeadLetterPublisher, MessageBus, TopicNames
from artio_orchestra_kafka.outage import is_outage
from artio_orchestra_kafka.retry import quarantined


class CancellationConsumer:
    def __init__(
        self,
        agent_id: str,
        tenant_id: str,
        project_id: str,
        bus: MessageBus,
        codec: ContractCodec,
        handler,
        dead_letter_publisher=None,
        retry_coordinator: Optional[ConsumerRetryCoordinator] = None,
    ) -> None:
        self._agent_id = agent_id
        self._tenant_id = tenant_id
        self._project_id = project_id
        self._topic = TopicNames.control(tenant_id, project_id)
        self._consumer_group = "artio-orchestra-agent-{}-control".format(agent_id)
        self._bus = bus
        self._codec = codec
        self._handler = handler
        self._dead_letters = dead_letter_publisher or DeadLetterPublisher(tenant_id, bus, codec)
        self._retries = retry_coordinator
        # Read from the bus when the database or the broker went away.
        self._unprocessed = None

    def process_once(self) -> Optional[Outcome]:
        record = self._unprocessed or self._bus.poll(self._topic, self._consumer_group)
        if record is None:
            return None
        self._unprocessed = None
        try:
            return self._take(record)
        except Exception as error:
            if is_outage(error):
                self._unprocessed = record  # a person's word is not lost for it
            raise

    def _take(self, record) -> Optional[Outcome]:
        if self._retries is not None:
            retry = self._retries.prepare(record, self._consumer_group)
            if retry is not None and retry.status == "EXHAUSTED":
                self._quarantine(record, self._retries.exhausted_error(retry))
                return None
        try:
            return self._process_record(record)
        except Exception as error:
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

    def _process_record(self, record) -> Optional[Outcome]:
        try:
            command = self._codec.decode_cancellation(record.value)
            self._validate(record.key, command)
        except (ContractDecodeError, ValueError) as error:
            self._quarantine(record, error)
            return None
        outcome = None
        if command.target_agent_id == self._agent_id:
            outcome = self._handler.cancel_execution(command)
        if self._retries is not None:
            self._retries.succeeded(record, self._consumer_group)
        self._bus.acknowledge(record, self._consumer_group)
        return outcome

    def _validate(self, key: str, command: CancelExecution) -> None:
        if key != self._project_id or command.project_id != self._project_id:
            raise ValueError("cancellation project does not match control topic")
        if command.tenant_id != self._tenant_id:
            raise ValueError("cancellation tenant does not match control topic")