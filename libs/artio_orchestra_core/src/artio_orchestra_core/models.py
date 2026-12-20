from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
import re
from typing import Dict, List, Optional
from urllib.parse import urlsplit
from uuid import UUID

from artio_orchestra_core.execution_identity import attempt_id as derive_attempt_id
from artio_orchestra_core.execution_identity import schedule_instance_id as derive_schedule_instance_id


class MessageType(str, Enum):
    WORK_DISPATCH = "WORK_DISPATCH"
    OUTCOME_FINAL = "OUTCOME_FINAL"
    OUTCOME_PROGRESS = "OUTCOME_PROGRESS"
    CHILD_HEARTBEAT = "CHILD_HEARTBEAT"


class RuntimeType(str, Enum):
    PYTHON = "PYTHON"
    JAR = "JAR"
    SHELL = "SHELL"
    SPARK = "SPARK"
    SQL = "SQL"
    CONTAINER = "CONTAINER"
    DATABRICKS = "DATABRICKS"
    LAMBDA = "LAMBDA"
    DATAFLOW = "DATAFLOW"
    CLOUD_FUNCTION = "CLOUD_FUNCTION"
    EMR = "EMR"
    DATAPROC = "DATAPROC"
    GLUE = "GLUE"
    AZURE_SYNAPSE = "AZURE_SYNAPSE"
    AZURE_FUNCTIONS = "AZURE_FUNCTIONS"


class ExecutionMode(str, Enum):
    LOCAL_POD = "LOCAL_POD"
    REMOTE = "REMOTE"


class OutcomeStatus(str, Enum):
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    RUNNING = "RUNNING"
    SKIPPED = "SKIPPED"
    CANCELLED = "CANCELLED"
    # The job's data committed and something after it is still to be done:
    # its evidence, its checkpoint or its archive (artio-run exits 3). Not a
    # failure: running it again sends the rows a second time, so nothing
    # retries it, no rerun or compensation action fires, and a dependant does
    # not run until a delivered evidence bundle moves the run to SUCCESS. On
    # the wire it is FAILED with status_detail COMMITTED_PENDING (see
    # schemas/outcome), so a reader that predates it still sees a run that
    # did not succeed.
    COMMITTED_PENDING = "COMMITTED_PENDING"


class TriggerType(str, Enum):
    TIME = "TIME"
    FILE_WATCH = "FILE_WATCH"
    JOB_DEPENDENCY = "JOB_DEPENDENCY"
    EVENT = "EVENT"
    RESOURCE = "RESOURCE"


class DependencyCondition(str, Enum):
    SUCCESS = "SUCCESS"
    FAILURE = "FAILURE"
    DONE = "DONE"
    STARTED = "STARTED"


class DependencyLogic(str, Enum):
    ALL = "ALL"
    ANY = "ANY"


class LockMode(str, Enum):
    SHARED = "SHARED"
    EXCLUSIVE = "EXCLUSIVE"


class CapacityClass(str, Enum):
    STANDARD = "STANDARD"
    SPOT_FIRST = "SPOT_FIRST"


class MisfirePolicy(str, Enum):
    CATCH_UP = "CATCH_UP"
    SKIP = "SKIP"
    RUN_ONCE = "RUN_ONCE"


class ActionEvent(str, Enum):
    SUCCESS = "SUCCESS"
    FAILURE = "FAILURE"
    LATE = "LATE"
    SLA_BREACH = "SLA_BREACH"


class ActionType(str, Enum):
    NOTIFY = "NOTIFY"
    RERUN = "RERUN"
    FORCE_DOWNSTREAM = "FORCE_DOWNSTREAM"
    SET_SIGNAL = "SET_SIGNAL"


class DatasetCriticality(str, Enum):
    LOW = "LOW"
    MEDIUM = "MEDIUM"
    HIGH = "HIGH"
    CRITICAL = "CRITICAL"


class DatasetLifecycleState(str, Enum):
    DRAFT = "DRAFT"
    ACTIVE = "ACTIVE"
    DEPRECATED = "DEPRECATED"
    RETIRED = "RETIRED"


class DigestAlgorithm(str, Enum):
    SHA256 = "SHA256"
    SHA384 = "SHA384"
    SHA512 = "SHA512"


class OperationType(str, Enum):
    DECODE = "DECODE"
    EXTRACT = "EXTRACT"
    TRANSFER = "TRANSFER"
    INGEST = "INGEST"
    TRANSFORM = "TRANSFORM"
    VERIFY = "VERIFY"
    REPLICATE = "REPLICATE"
    RESTORE = "RESTORE"
    PUBLISH = "PUBLISH"


class EvidenceStatus(str, Enum):
    STARTED = "STARTED"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    SKIPPED = "SKIPPED"


def _require_text(name: str, value: str) -> None:
    if not isinstance(value, str) or not value.strip():
        raise ValueError("{} must be a non-empty string".format(name))


def _require_utc(name: str, value: Optional[datetime]) -> None:
    if value is not None and (value.tzinfo is None or value.utcoffset() is None):
        raise ValueError("{} must be timezone-aware".format(name))


@dataclass(frozen=True)
class Dataset:
    dataset_id: str
    tenant_id: str
    project_id: str
    name: str
    owner_id: str
    steward_id: str
    created_at: datetime
    updated_at: datetime
    description: str = ""
    criticality: DatasetCriticality = DatasetCriticality.MEDIUM
    lifecycle_state: DatasetLifecycleState = DatasetLifecycleState.DRAFT
    classification: str = "INTERNAL"
    domain_profile: Optional[str] = None
    retention_days: Optional[int] = None
    legal_hold: bool = False
    tags: List[str] = field(default_factory=list)
    allowed_residency_regions: List[str] = field(default_factory=list)
    version: int = 1
    schema_version: str = "1.0.0"

    def __post_init__(self) -> None:
        for name in (
            "dataset_id", "tenant_id", "project_id", "name", "owner_id",
            "steward_id", "classification", "schema_version",
        ):
            _require_text(name, getattr(self, name))
        _require_utc("created_at", self.created_at)
        _require_utc("updated_at", self.updated_at)
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot precede created_at")
        if self.retention_days is not None and self.retention_days < 1:
            raise ValueError("retention_days must be positive when provided")
        if self.version < 1:
            raise ValueError("version must be positive")
        if self.domain_profile is not None:
            _require_text("domain_profile", self.domain_profile)
        for collection_name in ("tags", "allowed_residency_regions"):
            values = getattr(self, collection_name)
            if any(not isinstance(value, str) or not value.strip() for value in values):
                raise ValueError("{} must contain non-empty strings".format(collection_name))


@dataclass(frozen=True)
class DatasetVersion:
    dataset_version_id: str
    dataset_id: str
    tenant_id: str
    project_id: str
    producer_run_id: str
    schema_fingerprint: str
    definition_version: str
    created_at: datetime
    source_window_start: Optional[datetime] = None
    source_window_end: Optional[datetime] = None
    schema_version: str = "1.0.0"

    def __post_init__(self) -> None:
        for name in (
            "dataset_version_id", "dataset_id", "tenant_id", "project_id",
            "producer_run_id", "schema_fingerprint", "definition_version",
            "schema_version",
        ):
            _require_text(name, getattr(self, name))
        for name in ("created_at", "source_window_start", "source_window_end"):
            _require_utc(name, getattr(self, name))
        if (
            self.source_window_start is not None
            and self.source_window_end is not None
            and self.source_window_start > self.source_window_end
        ):
            raise ValueError("source_window_start cannot follow source_window_end")


@dataclass(frozen=True)
class ArtifactReference:
    artifact_id: str
    tenant_id: str
    project_id: str
    kind: str
    uri: str
    media_type: str
    digest_algorithm: DigestAlgorithm
    digest_value: str
    producer_run_id: str
    retention_class: str
    created_at: datetime
    size_bytes: Optional[int] = None
    schema_fingerprint: Optional[str] = None
    classification: str = "INTERNAL"
    schema_version: str = "1.0.0"

    def __post_init__(self) -> None:
        for name in (
            "artifact_id", "tenant_id", "project_id", "kind", "uri",
            "media_type", "digest_value", "producer_run_id", "retention_class",
            "classification", "schema_version",
        ):
            _require_text(name, getattr(self, name))
        _require_utc("created_at", self.created_at)
        if self.size_bytes is not None and self.size_bytes < 0:
            raise ValueError("size_bytes cannot be negative")
        if self.schema_fingerprint is not None:
            _require_text("schema_fingerprint", self.schema_fingerprint)
        if "@" in self.uri or "token=" in self.uri.lower() or "sig=" in self.uri.lower():
            raise ValueError("artifact uri must not contain embedded credentials")


@dataclass(frozen=True)
class EvidenceEvent:
    event_id: str
    tenant_id: str
    project_id: str
    correlation_id: str
    component_name: str
    component_version: str
    container_image_digest: str
    native_run_id: str
    environment_id: str
    identity_audit_handle: str
    operation_type: OperationType
    status: EvidenceStatus
    occurred_at: datetime
    causation_id: Optional[str] = None
    trace_id: Optional[str] = None
    schedule_instance_id: Optional[str] = None
    attempt_id: Optional[str] = None
    attempt_number: Optional[int] = None
    parent_attempt_id: Optional[str] = None
    input_artifact_ids: List[str] = field(default_factory=list)
    output_artifact_ids: List[str] = field(default_factory=list)
    consumed_dataset_version_ids: List[str] = field(default_factory=list)
    produced_dataset_version_ids: List[str] = field(default_factory=list)
    native_manifest_artifact_id: Optional[str] = None
    error_code: Optional[str] = None
    error_category: Optional[str] = None
    retryable: Optional[bool] = None
    schema_version: str = "1.0.0"

    def __post_init__(self) -> None:
        for name in (
            "event_id", "tenant_id", "project_id", "correlation_id",
            "component_name", "component_version", "native_run_id",
            "environment_id", "identity_audit_handle", "container_image_digest",
            "schema_version",
        ):
            _require_text(name, getattr(self, name))
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", self.container_image_digest):
            raise ValueError("container_image_digest must be sha256:<64 lowercase hex>")
        _require_utc("occurred_at", self.occurred_at)
        for optional_name in (
            "causation_id", "trace_id", "native_manifest_artifact_id",
            "error_code", "error_category", "schedule_instance_id",
            "attempt_id", "parent_attempt_id",
        ):
            value = getattr(self, optional_name)
            if value is not None:
                _require_text(optional_name, value)
        if self.attempt_number is not None and self.attempt_number < 0:
            raise ValueError("attempt_number cannot be negative")
        if self.attempt_number is not None and self.attempt_id is None:
            raise ValueError("attempt_number requires attempt_id")
        if self.status is EvidenceStatus.FAILED and self.error_code is None:
            raise ValueError("failed evidence requires error_code")
        if self.status is not EvidenceStatus.FAILED and any(
            value is not None for value in (self.error_code, self.error_category, self.retryable)
        ):
            raise ValueError("error details are only valid for failed evidence")
        for collection_name in (
            "input_artifact_ids", "output_artifact_ids",
            "consumed_dataset_version_ids", "produced_dataset_version_ids",
        ):
            values = getattr(self, collection_name)
            if any(not isinstance(value, str) or not value.strip() for value in values):
                raise ValueError("{} must contain non-empty strings".format(collection_name))


@dataclass(frozen=True)
class OcdsPublicationProfile:
    dataset_id: str
    tenant_id: str
    project_id: str
    ocds_version: str
    publisher_name: str
    publisher_uri: str
    ocid_prefix: str
    publication_policy_uri: str
    license_id: str
    field_mapping_artifact_id: str
    codelist_mapping_artifact_id: str
    created_at: datetime
    updated_at: datetime
    base_language: str = "en"
    extension_urls: List[str] = field(default_factory=list)
    release_packages: bool = True
    record_packages: bool = True
    api_access: bool = True
    bulk_download: bool = True
    tabular_publication: bool = True
    version: int = 1
    schema_version: str = "1.0.0"

    def __post_init__(self) -> None:
        for name in (
            "dataset_id", "tenant_id", "project_id", "ocds_version",
            "publisher_name", "publisher_uri", "ocid_prefix",
            "publication_policy_uri", "license_id", "base_language",
            "field_mapping_artifact_id", "codelist_mapping_artifact_id",
            "schema_version",
        ):
            _require_text(name, getattr(self, name))
        _require_utc("created_at", self.created_at)
        _require_utc("updated_at", self.updated_at)
        if self.updated_at < self.created_at:
            raise ValueError("updated_at cannot precede created_at")
        if self.version < 1:
            raise ValueError("version must be positive")
        if self.ocds_version.lower() == "latest":
            raise ValueError("ocds_version must pin an exact standard version")
        if not self.ocds_version[0].isdigit() or "." not in self.ocds_version:
            raise ValueError("ocds_version must be a numeric release version")
        if not self.ocid_prefix.startswith("ocds-") or len(self.ocid_prefix) <= 5:
            raise ValueError("ocid_prefix must be a registered OCDS prefix")
        for name in ("publisher_uri", "publication_policy_uri"):
            self._require_public_uri(name, getattr(self, name))
        for extension_url in self.extension_urls:
            self._require_public_uri("extension_url", extension_url)
        if not self.release_packages and not self.record_packages:
            raise ValueError("OCDS publication requires release or record packages")
        if not self.bulk_download and not self.api_access:
            raise ValueError("OCDS publication requires bulk download or API access")

    @staticmethod
    def _require_public_uri(name: str, value: str) -> None:
        parsed = urlsplit(value)
        if parsed.scheme != "https" or not parsed.netloc or parsed.username or parsed.password:
            raise ValueError("{} must be a credential-free HTTPS URI".format(name))


@dataclass(frozen=True)
class Envelope:
    message_id: str
    correlation_id: str
    message_type: MessageType
    timestamp: datetime
    source: str
    target: str
    project_id: str
    tenant_id: str
    extra_attributes: bytes = b""
    schema_version: str = "1.0.0"

    def __post_init__(self) -> None:
        for name in ("message_id", "correlation_id"):
            value = getattr(self, name)
            _require_text(name, value)
            try:
                UUID(value)
            except ValueError as error:
                raise ValueError("{} must be a UUID".format(name)) from error
        for name in ("schema_version", "source", "target", "project_id", "tenant_id"):
            _require_text(name, getattr(self, name))
        _require_utc("timestamp", self.timestamp)
        if not isinstance(self.extra_attributes, bytes):
            raise TypeError("extra_attributes must remain opaque bytes")


@dataclass(frozen=True)
class JobDependency:
    condition: DependencyCondition
    job_id: Optional[str] = None
    named_token: Optional[str] = None
    # A group dependency waits for every schedule carrying this group_id.
    group_id: Optional[str] = None
    cross_project: bool = False
    project_id: Optional[str] = None
    exit_codes: List[int] = field(default_factory=list)
    lookback_seconds: Optional[int] = None

    def __post_init__(self) -> None:
        targets = [bool(self.job_id), bool(self.named_token), bool(self.group_id)]
        if sum(targets) != 1:
            raise ValueError(
                "dependency requires exactly one of job_id, named_token, or group_id"
            )
        if self.cross_project and not self.project_id:
            raise ValueError("cross-project dependency requires project_id")
        if self.lookback_seconds is not None and self.lookback_seconds < 0:
            raise ValueError("lookback_seconds cannot be negative")


@dataclass(frozen=True)
class RuntimeResources:
    cpu: Optional[str] = None
    memory: Optional[str] = None
    gpu: int = 0
    pool: Optional[str] = None
    amount: int = 1
    max_concurrent: Optional[int] = None
    lock_mode: LockMode = LockMode.SHARED
    capacity_class: CapacityClass = CapacityClass.STANDARD
    fallback_pool: Optional[str] = None
    checkpoint_enabled: bool = False

    def __post_init__(self) -> None:
        if self.gpu < 0 or self.amount < 1:
            raise ValueError("resource quantities must be non-negative and amount at least one")
        if self.max_concurrent is not None and self.max_concurrent < 1:
            raise ValueError("max_concurrent must be at least one")
        if self.capacity_class is CapacityClass.SPOT_FIRST:
            if not self.pool or not self.fallback_pool:
                raise ValueError("SPOT_FIRST resources require pool and fallback_pool")
            if self.pool == self.fallback_pool:
                raise ValueError("SPOT_FIRST fallback_pool must differ from pool")
        elif self.fallback_pool is not None:
            raise ValueError("fallback_pool requires SPOT_FIRST capacity_class")


@dataclass(frozen=True)
class LaunchSpec:
    runtime_type: RuntimeType
    target_environment_ref: str
    execution_mode: ExecutionMode
    resources: RuntimeResources = field(default_factory=RuntimeResources)
    image: Optional[str] = None
    entrypoint: Optional[str] = None
    command: List[str] = field(default_factory=list)
    args: List[str] = field(default_factory=list)
    env: Dict[str, str] = field(default_factory=dict)
    artifact_ref: Optional[str] = None
    target_ref: Dict[str, str] = field(default_factory=dict)
    runtime_identity_ref: Optional[str] = None

    def __post_init__(self) -> None:
        _require_text("target_environment_ref", self.target_environment_ref)
        if self.execution_mode is ExecutionMode.LOCAL_POD and not self.image:
            raise ValueError("local-pod execution requires an image")
        if self.execution_mode is ExecutionMode.REMOTE and not self.target_ref:
            raise ValueError("remote execution requires target_ref")


@dataclass(frozen=True)
class TriggerContext:
    trigger_type: TriggerType
    triggered_at: datetime
    scheduled_for: Optional[datetime] = None
    details: Dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        _require_utc("triggered_at", self.triggered_at)
        _require_utc("scheduled_for", self.scheduled_for)


@dataclass(frozen=True)
class JobAction:
    on: ActionEvent
    action_type: ActionType
    parameters: Dict[str, str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        required_parameters = {
            ActionType.SET_SIGNAL: "signal",
            ActionType.NOTIFY: "channel",
            ActionType.FORCE_DOWNSTREAM: "job_id",
        }
        required = required_parameters.get(self.action_type)
        if required and not self.parameters.get(required, "").strip():
            raise ValueError("{} action requires {} parameter".format(self.action_type.value, required))


@dataclass(frozen=True)
class WorkDispatch:
    envelope: Envelope
    child_airflow_ref: str
    environment: str
    job_id: str
    job_type: str
    launch_spec: LaunchSpec
    trigger_context: TriggerContext
    schedule_instance_id: str = ""
    attempt_id: str = ""
    attempt_number: int = 0
    parent_attempt_id: Optional[str] = None
    priority: int = 0
    dependencies: List[JobDependency] = field(default_factory=list)
    dependency_logic: DependencyLogic = DependencyLogic.ALL
    timeout_seconds: Optional[int] = None
    retries: int = 0
    actions: List[JobAction] = field(default_factory=list)
    group_id: Optional[str] = None
    earliest_start: Optional[datetime] = None
    latest_start: Optional[datetime] = None
    must_complete_by: Optional[datetime] = None
    misfire_policy: MisfirePolicy = MisfirePolicy.SKIP

    def __post_init__(self) -> None:
        if self.envelope.message_type is not MessageType.WORK_DISPATCH:
            raise ValueError("work dispatch requires a WORK_DISPATCH envelope")
        for name in ("child_airflow_ref", "environment", "job_id", "job_type"):
            _require_text(name, getattr(self, name))
        instance_id = self.schedule_instance_id or derive_schedule_instance_id(
            self.envelope.message_id
        )
        if self.attempt_number < 0:
            raise ValueError("attempt_number cannot be negative")
        object.__setattr__(self, "schedule_instance_id", instance_id)
        object.__setattr__(
            self, "attempt_id", self.attempt_id or derive_attempt_id(instance_id, self.attempt_number)
        )
        if self.attempt_number == 0 and self.parent_attempt_id is not None:
            raise ValueError("initial attempt cannot have parent_attempt_id")
        if self.attempt_number > 0 and not self.parent_attempt_id:
            raise ValueError("retry attempt requires parent_attempt_id")
        if self.retries < 0 or (self.timeout_seconds is not None and self.timeout_seconds < 1):
            raise ValueError("retries cannot be negative and timeout must be positive")
        for name in ("earliest_start", "latest_start", "must_complete_by"):
            _require_utc(name, getattr(self, name))
        if self.earliest_start and self.latest_start and self.earliest_start > self.latest_start:
            raise ValueError("earliest_start cannot follow latest_start")
        if self.earliest_start and self.must_complete_by and self.earliest_start >= self.must_complete_by:
            raise ValueError("earliest_start must precede must_complete_by")
        if self.latest_start and self.must_complete_by and self.latest_start >= self.must_complete_by:
            raise ValueError("latest_start must precede must_complete_by")


@dataclass(frozen=True)
class Outcome:
    envelope: Envelope
    job_id: str
    run_id: str
    status: OutcomeStatus
    schedule_instance_id: str = ""
    attempt_id: str = ""
    attempt_number: int = 0
    parent_attempt_id: Optional[str] = None
    started_at: Optional[datetime] = None
    ended_at: Optional[datetime] = None
    duration_ms: Optional[int] = None
    exit_code: Optional[int] = None
    error: Optional[str] = None
    metrics: Dict[str, float] = field(default_factory=dict)
    outputs: Dict[str, str] = field(default_factory=dict)
    artifact_refs: List[str] = field(default_factory=list)
    produced_datasets: List[str] = field(default_factory=list)
    downstream_signals: List[str] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.envelope.message_type not in (MessageType.OUTCOME_FINAL, MessageType.OUTCOME_PROGRESS):
            raise ValueError("outcome requires an outcome envelope")
        if self.envelope.message_type is MessageType.OUTCOME_FINAL and self.status is OutcomeStatus.RUNNING:
            raise ValueError("a final outcome cannot have RUNNING status")
        for name in ("job_id", "run_id"):
            _require_text(name, getattr(self, name))
        instance_id = self.schedule_instance_id or self.run_id
        if self.attempt_number < 0:
            raise ValueError("attempt_number cannot be negative")
        object.__setattr__(self, "schedule_instance_id", instance_id)
        object.__setattr__(
            self, "attempt_id", self.attempt_id or derive_attempt_id(instance_id, self.attempt_number)
        )
        if self.attempt_number == 0 and self.parent_attempt_id is not None:
            raise ValueError("initial attempt cannot have parent_attempt_id")
        if self.attempt_number > 0 and not self.parent_attempt_id:
            raise ValueError("retry attempt requires parent_attempt_id")
        _require_utc("started_at", self.started_at)
        _require_utc("ended_at", self.ended_at)
        if self.started_at and self.ended_at and self.started_at > self.ended_at:
            raise ValueError("started_at cannot follow ended_at")
        if self.duration_ms is not None and self.duration_ms < 0:
            raise ValueError("duration_ms cannot be negative")


@dataclass(frozen=True)
class ChildHeartbeat:
    envelope: Envelope
    child_airflow_ref: str
    airflow_version: str
    executor: str
    triggerer_enabled: bool
    generic_dag_version: str

    def __post_init__(self) -> None:
        if self.envelope.message_type is not MessageType.CHILD_HEARTBEAT:
            raise ValueError("child heartbeat requires a CHILD_HEARTBEAT envelope")
        for name in (
            "child_airflow_ref",
            "airflow_version",
            "executor",
            "generic_dag_version",
        ):
            _require_text(name, getattr(self, name))


@dataclass(frozen=True)
class CancelExecution:
    command_id: str
    target_message_id: str
    tenant_id: str
    project_id: str
    target_agent_id: str
    job_id: str
    run_id: str
    requested_by: str
    requested_at: datetime
    reason: Optional[str] = None
    schema_version: str = "1.0.0"

    def __post_init__(self) -> None:
        for name in ("command_id", "target_message_id"):
            value = getattr(self, name)
            _require_text(name, value)
            try:
                UUID(value)
            except ValueError as error:
                raise ValueError("{} must be a UUID".format(name)) from error
        for name in (
            "tenant_id", "project_id", "target_agent_id", "job_id", "run_id",
            "requested_by", "schema_version",
        ):
            _require_text(name, getattr(self, name))
        _require_utc("requested_at", self.requested_at)
        if self.reason is not None and not self.reason.strip():
            raise ValueError("reason must be non-empty when provided")


@dataclass(frozen=True)
class DeadLetter:
    dead_letter_id: str
    tenant_id: str
    source_topic: str
    source_key: str
    source_partition: int
    source_offset: int
    consumer_group: str
    failed_at: datetime
    error_type: str
    error_message: str
    payload: bytes
    schema_version: str = "1.0.0"

    def __post_init__(self) -> None:
        _require_text("dead_letter_id", self.dead_letter_id)
        try:
            UUID(self.dead_letter_id)
        except ValueError as error:
            raise ValueError("dead_letter_id must be a UUID") from error
        for name in (
            "tenant_id", "source_topic", "source_key", "consumer_group",
            "error_type", "error_message", "schema_version",
        ):
            _require_text(name, getattr(self, name))
        if self.source_partition < 0 or self.source_offset < 0:
            raise ValueError("source partition and offset cannot be negative")
        _require_utc("failed_at", self.failed_at)
        if not isinstance(self.payload, bytes):
            raise TypeError("dead-letter payload must be bytes")


UTC = timezone.utc
