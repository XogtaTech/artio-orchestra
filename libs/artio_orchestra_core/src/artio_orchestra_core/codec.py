import json
from dataclasses import asdict
from io import BytesIO
from pathlib import Path
from typing import Any, Dict, Type, TypeVar

from fastavro import parse_schema, schemaless_reader, schemaless_writer

from artio_orchestra_core.models import (
    ActionEvent,
    ActionType,
    ArtifactReference,
    CancelExecution,
    CapacityClass,
    ChildHeartbeat,
    DeadLetter,
    DigestAlgorithm,
    DependencyCondition,
    DependencyLogic,
    Envelope,
    EvidenceEvent,
    EvidenceStatus,
    ExecutionMode,
    JobAction,
    JobDependency,
    LaunchSpec,
    LockMode,
    MessageType,
    MisfirePolicy,
    Outcome,
    OutcomeStatus,
    OperationType,
    RuntimeResources,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)

Message = TypeVar(
    "Message",
    WorkDispatch,
    Outcome,
    ChildHeartbeat,
    CancelExecution,
    DeadLetter,
    ArtifactReference,
    EvidenceEvent,
)


class ContractDecodeError(ValueError):
    pass


class ContractCodec:
    def __init__(self, repository_root: Path) -> None:
        named_schemas: Dict[str, Any] = {}
        envelope = self._read(repository_root / "schemas/envelope/envelope.avsc")
        parse_schema(envelope, named_schemas=named_schemas)
        self._dispatch_schema = parse_schema(
            self._read(repository_root / "schemas/work_dispatch/work_dispatch.avsc"),
            named_schemas=named_schemas,
        )
        self._outcome_schema = parse_schema(
            self._read(repository_root / "schemas/outcome/outcome.avsc"),
            named_schemas=named_schemas,
        )
        self._heartbeat_schema = parse_schema(
            self._read(repository_root / "schemas/heartbeat/heartbeat.avsc"),
            named_schemas=named_schemas,
        )
        self._cancellation_schema = parse_schema(
            self._read(repository_root / "schemas/cancellation/cancel_execution.avsc")
        )
        self._dead_letter_schema = parse_schema(
            self._read(repository_root / "schemas/dead_letter/dead_letter.avsc")
        )
        self._artifact_schema = parse_schema(
            self._read(repository_root / "schemas/governance/artifact_reference.avsc")
        )
        self._evidence_schema = parse_schema(
            self._read(repository_root / "schemas/governance/evidence_event.avsc")
        )

    @staticmethod
    def _read(path: Path) -> Dict[str, Any]:
        with path.open(encoding="utf-8") as schema_file:
            return json.load(schema_file)

    def encode(self, message: Message) -> bytes:
        schema = self._schema_for(type(message))
        buffer = BytesIO()
        record = self._to_record(message)
        if isinstance(message, Outcome):
            record = _outcome_wire_status(record)
        schemaless_writer(buffer, schema, record)
        return buffer.getvalue()

    def decode_dispatch(self, payload: bytes) -> WorkDispatch:
        return self._decode(payload, self._dispatch_schema, self._dispatch_from_record)

    def decode_outcome(self, payload: bytes) -> Outcome:
        return self._decode(payload, self._outcome_schema, self._outcome_from_record)

    def decode_heartbeat(self, payload: bytes) -> ChildHeartbeat:
        return self._decode(payload, self._heartbeat_schema, self._heartbeat_from_record)

    def decode_cancellation(self, payload: bytes) -> CancelExecution:
        return self._decode(payload, self._cancellation_schema, lambda record: CancelExecution(**record))

    def decode_dead_letter(self, payload: bytes) -> DeadLetter:
        return self._decode(payload, self._dead_letter_schema, lambda record: DeadLetter(**record))

    def decode_artifact(self, payload: bytes) -> ArtifactReference:
        return self._decode(payload, self._artifact_schema, self._artifact_from_record)

    def decode_evidence(self, payload: bytes) -> EvidenceEvent:
        return self._decode(payload, self._evidence_schema, self._evidence_from_record)

    @classmethod
    def _decode(cls, payload: bytes, schema: Dict[str, Any], builder):
        try:
            return builder(cls._read_record(payload, schema))
        except (EOFError, IndexError, KeyError, TypeError, UnicodeDecodeError, ValueError) as error:
            raise ContractDecodeError("contract payload is invalid") from error

    def _schema_for(self, message_type: Type[Message]) -> Dict[str, Any]:
        if message_type is WorkDispatch:
            return self._dispatch_schema
        if message_type is Outcome:
            return self._outcome_schema
        if message_type is ChildHeartbeat:
            return self._heartbeat_schema
        if message_type is CancelExecution:
            return self._cancellation_schema
        if message_type is DeadLetter:
            return self._dead_letter_schema
        if message_type is ArtifactReference:
            return self._artifact_schema
        if message_type is EvidenceEvent:
            return self._evidence_schema
        raise TypeError("unsupported message type: {}".format(message_type.__name__))

    @staticmethod
    def _read_record(payload: bytes, schema: Dict[str, Any]) -> Dict[str, Any]:
        return schemaless_reader(BytesIO(payload), schema)

    @staticmethod
    def _to_record(message: Message) -> Dict[str, Any]:
        record = asdict(message)
        return _enum_values(record)

    @staticmethod
    def _envelope_from_record(record: Dict[str, Any]) -> Envelope:
        return Envelope(
            message_id=record["message_id"],
            correlation_id=record["correlation_id"],
            schema_version=record["schema_version"],
            message_type=MessageType(record["message_type"]),
            timestamp=record["timestamp"],
            source=record["source"],
            target=record["target"],
            project_id=record["project_id"],
            tenant_id=record["tenant_id"],
            extra_attributes=record["extra_attributes"],
        )

    @classmethod
    def _dispatch_from_record(cls, record: Dict[str, Any]) -> WorkDispatch:
        launch = record["launch_spec"]
        resources = launch.pop("resources")
        trigger = record["trigger_context"]
        return WorkDispatch(
            envelope=cls._envelope_from_record(record["envelope"]),
            child_airflow_ref=record["child_airflow_ref"],
            environment=record["environment"],
            job_id=record["job_id"],
            job_type=record["job_type"],
            priority=record["priority"],
            dependencies=[JobDependency(condition=DependencyCondition(item.pop("condition")), **item) for item in record["dependencies"]],
            dependency_logic=DependencyLogic(record["dependency_logic"]),
            timeout_seconds=record["timeout_seconds"],
            retries=record["retries"],
            launch_spec=LaunchSpec(
                runtime_type=RuntimeType(launch.pop("runtime_type")),
                execution_mode=ExecutionMode(launch.pop("execution_mode")),
                resources=RuntimeResources(
                    lock_mode=LockMode(resources.pop("lock_mode")),
                    capacity_class=CapacityClass(resources.pop("capacity_class")),
                    **resources
                ),
                **launch,
            ),
            trigger_context=TriggerContext(trigger_type=TriggerType(trigger.pop("trigger_type")), **trigger),
            actions=[JobAction(on=ActionEvent(item.pop("on")), action_type=ActionType(item.pop("action_type")), **item) for item in record["actions"]],
            group_id=record["group_id"],
            earliest_start=record["earliest_start"],
            latest_start=record["latest_start"],
            must_complete_by=record["must_complete_by"],
            misfire_policy=MisfirePolicy(record["misfire_policy"]),
        )

    @classmethod
    def _outcome_from_record(cls, record: Dict[str, Any]) -> Outcome:
        status = OutcomeStatus(record.pop("status"))
        detail = record.pop("status_detail", None)
        if status is OutcomeStatus.FAILED and detail == OutcomeStatus.COMMITTED_PENDING.value:
            status = OutcomeStatus.COMMITTED_PENDING
        return Outcome(
            envelope=cls._envelope_from_record(record.pop("envelope")),
            status=status,
            **record,
        )

    @classmethod
    def _heartbeat_from_record(cls, record: Dict[str, Any]) -> ChildHeartbeat:
        return ChildHeartbeat(
            envelope=cls._envelope_from_record(record.pop("envelope")),
            **record,
        )

    @staticmethod
    def _artifact_from_record(record: Dict[str, Any]) -> ArtifactReference:
        return ArtifactReference(
            digest_algorithm=DigestAlgorithm(record.pop("digest_algorithm")),
            **record,
        )

    @staticmethod
    def _evidence_from_record(record: Dict[str, Any]) -> EvidenceEvent:
        return EvidenceEvent(
            operation_type=OperationType(record.pop("operation_type")),
            status=EvidenceStatus(record.pop("status")),
            **record,
        )


def _enum_values(value: Any) -> Any:
    if isinstance(value, dict):
        return {key: _enum_values(item) for key, item in value.items()}
    if isinstance(value, list):
        return [_enum_values(item) for item in value]
    if hasattr(value, "value"):
        return value.value
    return value


# Statuses the outcome contract's status enum cannot carry without breaking
# FULL_TRANSITIVE compatibility travel as the nearest status it has, refined
# by status_detail. COMMITTED_PENDING is FAILED on the wire: a reader that
# predates the detail sees a run that did not succeed, which keeps every
# dependant waiting, rather than one that did.
_WIRE_STATUS = {OutcomeStatus.COMMITTED_PENDING.value: OutcomeStatus.FAILED.value}


def _outcome_wire_status(record: Dict[str, Any]) -> Dict[str, Any]:
    status = record["status"]
    record["status_detail"] = status if status in _WIRE_STATUS else None
    record["status"] = _WIRE_STATUS.get(status, status)
    return record
