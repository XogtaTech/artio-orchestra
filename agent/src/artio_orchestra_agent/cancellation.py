from typing import Optional

from artio_orchestra_core import CancelExecution, ContractCodec, ContractDecodeError, Outcome
from artio_orchestra_kafka import ConsumerRetryCoordinator, DeadLetterPublisher, MessageBus, TopicNames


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

    def process_once(self) -> Optional[Outcome]:
        record = self._bus.poll(self._topic, self._consumer_group)
        if record is None:
            return None
        if self._retries is not None:
            retry = self._retries.prepare(record, self._consumer_group)
            if retry is not None and retry.status == "EXHAUSTED":
                self._dead_letters.quarantine(
                    record, self._consumer_group,
                    self._retries.exhausted_error(retry),
                )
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
            self._dead_letters.quarantine(
                record, self._consumer_group,
                self._retries.exhausted_error(retry),
            )
            self._retries.succeeded(record, self._consumer_group)
            return None

    def _process_record(self, record) -> Optional[Outcome]:
        try:
            command = self._codec.decode_cancellation(record.value)
            self._validate(record.key, command)
        except (ContractDecodeError, ValueError) as error:
            self._dead_letters.quarantine(record, self._consumer_group, error)
            if self._retries is not None:
                self._retries.succeeded(record, self._consumer_group)
            return None
        outcome = None
        if command.target_agent_id == self._agent_id:
            outcome = self._handler.cancel_execution(command)
        self._bus.acknowledge(record, self._consumer_group)
        if self._retries is not None:
            self._retries.succeeded(record, self._consumer_group)
        return outcome

    def _validate(self, key: str, command: CancelExecution) -> None:
        if key != self._project_id or command.project_id != self._project_id:
            raise ValueError("cancellation project does not match control topic")
        if command.tenant_id != self._tenant_id:
            raise ValueError("cancellation tenant does not match control topic")