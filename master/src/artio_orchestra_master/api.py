import os
import hashlib
import json
import re
import logging
from base64 import b64decode, b64encode
from dataclasses import asdict
from datetime import date, datetime, time, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Dict, List, Literal, Mapping, Optional, Set
from uuid import NAMESPACE_URL, UUID, uuid4, uuid5

from fastapi import Depends, FastAPI, Header, HTTPException, Query, Request, status
from fastapi.responses import JSONResponse, PlainTextResponse, Response
from starlette.concurrency import run_in_threadpool
from pydantic import BaseModel, ConfigDict, Field, field_validator

from artio_orchestra_calendar import BusinessCalendar
from artio_orchestra_calendar.presets import PresetError, preset_calendar, preset_summaries
from artio_orchestra_core import secretenv
from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    ArtifactReference,
    CancelExecution,
    ContractCodec,
    Dataset,
    Envelope,
    MessageType,
    Outcome,
    canonical_bundle,
    DatasetCriticality,
    DatasetLifecycleState,
    DatasetVersion,
    DigestAlgorithm,
    DependencyCondition,
    DependencyLogic,
    ExecutionMode,
    EvidenceEvent,
    EvidenceStatus,
    JobAction,
    JobDependency,
    LaunchSpec,
    LockMode,
    MisfirePolicy,
    OutcomeStatus,
    OperationType,
    OcdsPublicationProfile,
    RuntimeResources,
    RuntimeType,
    configure_json_logging,
    new_trace_context,
    reset_trace_context,
    set_trace_context,
)
from artio_orchestra_identity.oidc_issuer import (
    DISCOVERY_PATH,
    JWKS_PATH,
    discovery_document,
    jwks_document,
    load_public_keys,
)
from artio_orchestra_identity.own_link import attributes_json
from artio_orchestra_kafka import TopicNames
from artio_orchestra_master import run_evidence
from artio_orchestra_master.dispatch_outbox import (
    DispatchRecord,
    DuplicateDispatchError,
    PostgresDispatchOutbox,
)
from artio_orchestra_master.dataset_registry import PostgresDatasetRegistry
from artio_orchestra_master.project_registry import PostgresProjectRegistry
from artio_orchestra_master.evidence_store import PostgresEvidenceStore
from artio_orchestra_master.impact_analysis import ImpactAnalyzer
from artio_orchestra_master.sla_prediction import QuantileSlaPredictor
from artio_orchestra_master.registry import (
    EnvironmentKind,
    JobDefinition,
    TargetEnvironment,
)
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.recovery_policy import RecoveryPolicy
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.run_requests import RunRequest, PostgresRunRequestStore
from artio_orchestra_master.audit import PostgresAuditStore
from artio_orchestra_master.calendar_store import PostgresCalendarStore
from artio_orchestra_master.heartbeats import ChildHealthStatus, PostgresHeartbeatStore
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_master.scheduler_partitions import AgentGroup, PostgresAgentGroupStore
from artio_orchestra_master.scheduler import EventTrigger, ResourceRequirement, ScheduledJob, TimeTrigger
from artio_orchestra_master.retention import PostgresRetentionMetrics
from artio_orchestra_master.reporting import ReportDefinition, PostgresReportStore, render_report
from artio_orchestra_master.metering import METER_NAME, PostgresWorkloadMeter
from artio_orchestra_master.auth import (
    admin_channel_problem, admin_role, AuthenticationError, HmacJwtAuthenticator, JwksJwtAuthenticator,
    peer_is_trusted, Principal, TRUSTED_PROXIES_ENV, trusted_proxy_networks,
)


LOGGER = logging.getLogger("artio-orchestra.master.api")
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from artio_orchestra_master.storage import MasterStorageConfiguration


class EnvironmentInput(BaseModel):
    environment_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    kind: EnvironmentKind
    region: str = Field(min_length=1)
    runtime_identity_ref: str = Field(min_length=1)
    serving_agents: List[str] = Field(min_length=1)
    endpoints: Dict[str, str] = Field(default_factory=dict)


class EnvironmentView(EnvironmentInput):
    project_id: str
    version: int


class AgentGroupInput(BaseModel):
    group_id: str = Field(min_length=1)
    agents: List[str] = Field(min_length=1)


class AgentGroupView(AgentGroupInput):
    project_id: str
    version: int


class BusinessCalendarInput(BaseModel):
    calendar_id: str = Field(min_length=1)
    time_zone: str = Field(min_length=1)
    working_weekdays: Set[int] = Field(default_factory=lambda: {0, 1, 2, 3, 4})
    holidays: Set[date] = Field(default_factory=set)
    additional_business_days: Set[date] = Field(default_factory=set)


class CalendarPresetInput(BaseModel):
    preset_id: Optional[str] = None
    calendar_id: str = ""
    years: List[int] = Field(min_length=1)


class BusinessCalendarView(BusinessCalendarInput):
    project_id: str
    version: int


class ResourceInput(BaseModel):
    cpu: Optional[str] = None
    memory: Optional[str] = None
    gpu: int = Field(default=0, ge=0)
    pool: Optional[str] = None
    amount: int = Field(default=1, ge=1)
    max_concurrent: Optional[int] = Field(default=None, ge=1)
    lock_mode: LockMode = LockMode.SHARED


class LaunchInput(BaseModel):
    runtime_type: RuntimeType
    target_environment_ref: str = Field(min_length=1)
    execution_mode: ExecutionMode
    resources: ResourceInput = Field(default_factory=ResourceInput)
    image: Optional[str] = None
    entrypoint: Optional[str] = None
    command: List[str] = Field(default_factory=list)
    args: List[str] = Field(default_factory=list)
    env: Dict[str, str] = Field(default_factory=dict)
    artifact_ref: Optional[str] = None
    target_ref: Dict[str, str] = Field(default_factory=dict)
    runtime_identity_ref: Optional[str] = None


class RecoveryPolicyInput(BaseModel):
    restart: bool = False
    partial_rerun: bool = False
    restart_exit_codes: List[int] = Field(default_factory=list)
    restart_error_contains: List[str] = Field(default_factory=list)
    compensating_job_id: str = ""
    escalation_channels: List[str] = Field(default_factory=list)


class JobFields(BaseModel):
    job_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    job_type: str = Field(min_length=1)
    launch_spec: LaunchInput
    dependencies: List[str] = Field(default_factory=list)
    priority: int = 0
    timeout_seconds: Optional[int] = Field(default=None, ge=1)
    recovery_policy: RecoveryPolicyInput = Field(default_factory=RecoveryPolicyInput)
    extra_attributes_base64: str = ""
    enabled: bool = True


class JobInput(JobFields):
    # Not a setting. It was one that did nothing, so a value is refused rather
    # than taken for a number of retries.
    retries: int = 0

    @field_validator("retries")
    @classmethod
    def _no_retries(cls, value: int) -> int:
        if value != 0:
            raise ValueError(
                "retries is not supported: set recovery_policy.restart to true to retry a failed run once"
            )
        return value


class JobView(JobFields):
    project_id: str
    version: int


class RunParametersInput(BaseModel):
    """What an operator supplies with Run now: the run's parameters. Each
    reaches the job as ARTIO_ORCHESTRA_PARAM_<NAME>. Names are identifiers; values are
    short text — a mode, a date, a file — never a secret."""
    parameters: Dict[str, str] = Field(default_factory=dict)

    @field_validator("parameters")
    @classmethod
    def _names(cls, value: Dict[str, str]) -> Dict[str, str]:
        for name, text in value.items():
            if not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", name):
                raise ValueError("parameter name {!r} must be an identifier".format(name))
            if len(text) > 1000:
                raise ValueError("parameter {!r} is too long".format(name))
        return value


class RunRequestView(BaseModel):
    request_id: str
    project_id: str
    job_id: str
    requested_by: str
    requested_at: datetime


class RunRequestStatusView(RunRequestView):
    status: str
    message_id: Optional[str] = None
    correlation_id: Optional[str] = None
    dispatched_at: Optional[datetime] = None


class CancellationInput(BaseModel):
    reason: Optional[str] = Field(default=None, min_length=1, max_length=1000)


class CancellationView(BaseModel):
    command_id: str
    target_message_id: str
    project_id: str
    job_id: str
    run_id: str
    target_agent_id: str
    requested_by: str
    requested_at: datetime
    reason: Optional[str] = None


class NotificationView(BaseModel):
    notification_id: str
    project_id: str
    channel: str
    subject: str
    message: str
    created_at: datetime
    status: str
    attempt_count: int
    available_at: Optional[datetime] = None
    claimed_at: Optional[datetime] = None
    last_error: Optional[str] = None
    via_proxy: bool = False
    proxy: Optional[str] = None


class IdentityGrantInput(BaseModel):
    identity_ref: str = Field(min_length=1)


class TimeTriggerInput(BaseModel):
    time_zone: str = Field(min_length=1)
    cron: Optional[str] = None
    run_times: List[time] = Field(default_factory=list)
    days_of_week: Set[int] = Field(default_factory=set)
    months: Set[int] = Field(default_factory=set)
    business_calendar_id: Optional[str] = None
    include_calendar: Optional[str] = None
    exclude_calendar: Optional[str] = None
    nth_business_day: Optional[int] = None


class DependencyInput(BaseModel):
    condition: DependencyCondition
    job_id: Optional[str] = None
    named_token: Optional[str] = None
    group_id: Optional[str] = None
    cross_project: bool = False
    project_id: Optional[str] = None
    exit_codes: List[int] = Field(default_factory=list)
    lookback_seconds: Optional[int] = Field(default=None, ge=0)


class EventTriggerInput(BaseModel):
    event_key: str = Field(min_length=1)


class ResourceRequirementInput(BaseModel):
    resource: str = Field(min_length=1)
    amount: int = Field(default=1, ge=1)


class ActionInput(BaseModel):
    on: ActionEvent
    action_type: ActionType
    parameters: Dict[str, str] = Field(default_factory=dict)


class ScheduleInput(BaseModel):
    tenant_id: str = Field(min_length=1)
    child_airflow_ref: str = Field(min_length=1)
    environment_name: str = Field(min_length=1)
    time_trigger: Optional[TimeTriggerInput] = None
    dependencies: List[DependencyInput] = Field(default_factory=list)
    dependency_logic: DependencyLogic = DependencyLogic.ALL
    # Either form is accepted; any one of the events releases the schedule.
    event_trigger: Optional[EventTriggerInput] = None
    event_triggers: List[EventTriggerInput] = Field(default_factory=list)
    global_resource: Optional[ResourceRequirementInput] = None
    local_trigger_details: Dict[str, str] = Field(default_factory=dict)
    actions: List[ActionInput] = Field(default_factory=list)
    group_id: Optional[str] = None
    earliest_start: Optional[datetime] = None
    latest_start: Optional[datetime] = None
    must_complete_by: Optional[datetime] = None
    misfire_policy: MisfirePolicy = MisfirePolicy.SKIP


class ScheduleView(ScheduleInput):
    project_id: str
    job_id: str
    version: int


class RegistrationInput(BaseModel):
    """A job and its schedule, written together or not at all."""

    registration_id: str = Field(min_length=1, max_length=200)
    job: JobInput
    schedule: ScheduleInput
    # The versions read; absent means the job (or schedule) must not exist yet.
    expected_job_version: Optional[int] = Field(default=None, ge=1)
    expected_schedule_version: Optional[int] = Field(default=None, ge=1)


class RegistrationView(BaseModel):
    job: Optional[JobView]
    schedule: Optional[ScheduleView]
    # Set when the pair was last written through this endpoint.
    registration_id: Optional[str]
    # The job's dispatches with no final outcome yet (dispatched or running).
    inflight: int


class EventInput(BaseModel):
    occurrence_id: Optional[str] = Field(default=None, min_length=1)
    occurred_at: Optional[datetime] = None


class EventView(BaseModel):
    project_id: str
    event_key: str
    occurrence_id: str


class ActiveEventView(EventView):
    occurred_at: datetime


class ResourceCapacityInput(BaseModel):
    capacity: int = Field(ge=0)


class ResourceCapacityView(ResourceCapacityInput):
    project_id: str
    resource: str
    available: int


class AuditView(BaseModel):
    audit_id: str
    request_id: str
    occurred_at: datetime
    operator_id: str
    project_id: str
    method: str
    path: str
    status_code: int
    # The record's place in its project's hash chain (docs/retention.md).
    sequence: int
    previous_sha256: str
    record_sha256: str


class DatasetInput(BaseModel):
    dataset_id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    description: str = ""
    owner_id: str = Field(min_length=1)
    steward_id: str = Field(min_length=1)
    criticality: DatasetCriticality = DatasetCriticality.MEDIUM
    lifecycle_state: DatasetLifecycleState = DatasetLifecycleState.DRAFT
    classification: str = Field(default="INTERNAL", min_length=1)
    domain_profile: Optional[str] = Field(default=None, min_length=1)
    retention_days: Optional[int] = Field(default=None, ge=1)
    legal_hold: bool = False
    tags: List[str] = Field(default_factory=list)
    allowed_residency_regions: List[str] = Field(default_factory=list)


class DatasetView(DatasetInput):
    project_id: str
    created_at: datetime
    updated_at: datetime
    version: int


class DatasetVersionInput(BaseModel):
    dataset_version_id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    producer_run_id: str = Field(min_length=1)
    schema_fingerprint: str = Field(min_length=1)
    definition_version: str = Field(min_length=1)
    source_window_start: Optional[datetime] = None
    source_window_end: Optional[datetime] = None
    created_at: Optional[datetime] = None


class DatasetVersionView(DatasetVersionInput):
    dataset_id: str
    project_id: str
    created_at: datetime


class ArtifactInput(BaseModel):
    artifact_id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    kind: str = Field(min_length=1)
    uri: str = Field(min_length=1)
    media_type: str = Field(min_length=1)
    digest_algorithm: DigestAlgorithm = DigestAlgorithm.SHA256
    digest_value: str = Field(min_length=1)
    producer_run_id: str = Field(min_length=1)
    retention_class: str = Field(min_length=1)
    created_at: Optional[datetime] = None
    size_bytes: Optional[int] = Field(default=None, ge=0)
    schema_fingerprint: Optional[str] = Field(default=None, min_length=1)
    classification: str = Field(default="INTERNAL", min_length=1)


class ArtifactView(ArtifactInput):
    project_id: str
    created_at: datetime


class EvidenceEventInput(BaseModel):
    event_id: str = Field(min_length=1)
    tenant_id: str = Field(min_length=1)
    correlation_id: str = Field(min_length=1)
    causation_id: Optional[str] = Field(default=None, min_length=1)
    trace_id: Optional[str] = Field(default=None, min_length=1)
    component_name: str = Field(min_length=1)
    component_version: str = Field(min_length=1)
    container_image_digest: str = Field(pattern=r"^sha256:[0-9a-f]{64}$")
    native_run_id: str = Field(min_length=1)
    environment_id: str = Field(min_length=1)
    schedule_instance_id: Optional[str] = Field(default=None, min_length=1)
    attempt_id: Optional[str] = Field(default=None, min_length=1)
    attempt_number: Optional[int] = Field(default=None, ge=0)
    parent_attempt_id: Optional[str] = Field(default=None, min_length=1)
    identity_audit_handle: str = Field(min_length=1)
    operation_type: OperationType
    status: EvidenceStatus
    input_artifact_ids: List[str] = Field(default_factory=list)
    output_artifact_ids: List[str] = Field(default_factory=list)
    consumed_dataset_version_ids: List[str] = Field(default_factory=list)
    produced_dataset_version_ids: List[str] = Field(default_factory=list)
    native_manifest_artifact_id: Optional[str] = Field(default=None, min_length=1)
    error_code: Optional[str] = Field(default=None, min_length=1)
    error_category: Optional[str] = Field(default=None, min_length=1)
    retryable: Optional[bool] = None
    occurred_at: Optional[datetime] = None


class EvidenceEventView(EvidenceEventInput):
    project_id: str
    occurred_at: datetime


class OpenLineageExtensibleModel(BaseModel):
    model_config = ConfigDict(extra="allow", populate_by_name=True)


class OpenLineageRunInput(OpenLineageExtensibleModel):
    run_id: UUID = Field(alias="runId")
    facets: Dict[str, Any] = Field(default_factory=dict)


class OpenLineageJobInput(OpenLineageExtensibleModel):
    namespace: str = Field(min_length=1)
    name: str = Field(min_length=1)
    facets: Dict[str, Any] = Field(default_factory=dict)


class OpenLineageDatasetInput(OpenLineageExtensibleModel):
    namespace: str = Field(min_length=1)
    name: str = Field(min_length=1)
    facets: Dict[str, Any] = Field(default_factory=dict)


class OpenLineageRunEventInput(OpenLineageExtensibleModel):
    event_time: datetime = Field(alias="eventTime")
    event_type: Literal["START", "RUNNING", "COMPLETE", "ABORT", "FAIL", "OTHER"] = Field(alias="eventType")
    run: OpenLineageRunInput
    job: OpenLineageJobInput
    inputs: List[OpenLineageDatasetInput] = Field(default_factory=list)
    outputs: List[OpenLineageDatasetInput] = Field(default_factory=list)
    producer: str = Field(min_length=1)
    schema_url: str = Field(alias="schemaURL", min_length=1)


class OcdsProfileInput(BaseModel):
    tenant_id: str = Field(min_length=1)
    ocds_version: str = Field(min_length=1)
    publisher_name: str = Field(min_length=1)
    publisher_uri: str = Field(min_length=1)
    ocid_prefix: str = Field(min_length=1)
    publication_policy_uri: str = Field(min_length=1)
    license_id: str = Field(min_length=1)
    field_mapping_artifact_id: str = Field(min_length=1)
    codelist_mapping_artifact_id: str = Field(min_length=1)
    base_language: str = Field(default="en", min_length=1)
    extension_urls: List[str] = Field(default_factory=list)
    release_packages: bool = True
    record_packages: bool = True
    api_access: bool = True
    bulk_download: bool = True
    tabular_publication: bool = True


class OcdsProfileView(OcdsProfileInput):
    dataset_id: str
    project_id: str
    created_at: datetime
    updated_at: datetime
    version: int


class RunAttemptView(BaseModel):
    attempt_id: str
    attempt_number: int
    parent_attempt_id: Optional[str]
    status: OutcomeStatus
    started_at: Optional[datetime]
    ended_at: Optional[datetime]
    duration_ms: Optional[int]
    exit_code: Optional[int]
    error: Optional[str]
    updated_at: datetime


class RunView(BaseModel):
    project_id: str
    job_id: str
    run_id: str
    correlation_id: str
    status: OutcomeStatus
    started_at: Optional[datetime]
    ended_at: Optional[datetime]
    duration_ms: Optional[int]
    exit_code: Optional[int]
    error: Optional[str]
    metrics: Dict[str, float]
    outputs: Dict[str, str]
    artifact_refs: List[str]
    produced_datasets: List[str]
    downstream_signals: List[str]
    updated_at: datetime
    attempts: List[RunAttemptView] = Field(default_factory=list)
    evidence: Optional["RunEvidenceView"] = None
    # The egress proxy (redacted host:port) the Agent ran it with; None when direct.
    proxy: Optional[str] = None


class DeliveryView(BaseModel):
    """The bundle's ``delivery``: what happened to the run's rows and checkpoint."""
    data: Optional[str] = None
    checkpoint: Optional[str] = None
    rows_must_not_be_resent: Optional[bool] = None


class DQResultView(BaseModel):
    """One data-quality verdict from the bundle's ``dq``: pass, warn, fail,
    not_applicable (nothing to compare) or indeterminate (could not compare).
    Neither of the last two is a pass."""
    check: str
    verdict: str
    detail: Optional[str] = None
    reason: Optional[str] = None
    on_fail: Optional[str] = None


class RunStateView(BaseModel):
    """artio-run's run-state.json, as the Agent read it when the run ended."""
    model_config = ConfigDict(extra="allow")
    native_run_id: Optional[str] = None
    data: Optional[str] = None
    checkpoint: Optional[str] = None
    evidence: Optional[str] = None
    rows_must_not_be_resent: Optional[bool] = None
    guidance: Optional[str] = None
    run_dir: Optional[str] = None
    pending: List[str] = Field(default_factory=list)


class RunEvidenceView(BaseModel):
    """A run's evidence. ``evidence`` is DELIVERED (Orchestra holds the signed
    bundle), PENDING (it is expected and has not arrived), REJECTED (it was
    refused; ``run_state.evidence_error`` says why), MISSING (a failed run left
    none) or NOT_REQUESTED.
    ``signature`` is RECORDED when the bundle's signature was kept and can be
    checked again (``artio-orchestra signed-bundle export``)."""
    evidence: str
    signature: str = run_evidence.SIGNATURE_NOT_RECORDED
    agent_id: Optional[str] = None
    native_run_id: Optional[str] = None
    pending: List[str] = Field(default_factory=list)
    run_state: Optional[RunStateView] = None
    delivery: Optional[DeliveryView] = None
    dq: List[DQResultView] = Field(default_factory=list)
    resolved_at: Optional[datetime] = None


RunView.model_rebuild()


class RunEvidenceInput(BaseModel):
    """A run's evidence bundle, delivered after the run, and the Agent's
    attestation of it (``python -m artio_orchestra_agent.evidence sign``)."""
    bundle: Dict[str, Any]
    attestation: Dict[str, Any]


class RunEvidenceSubmissionView(BaseModel):
    project_id: str
    run_id: str
    correlation_id: str
    native_run_id: Optional[str]
    dispatch_id: str
    status: Literal["QUEUED"] = "QUEUED"


class ReportInput(BaseModel):
    report_id: str = Field(min_length=1)
    name: str = Field(min_length=1)
    columns: List[str] = Field(min_length=1)
    output_format: Literal["CSV", "JSON"] = "JSON"
    job_id: Optional[str] = None
    status: Optional[OutcomeStatus] = None
    delivery_interval_minutes: Optional[int] = Field(default=None, ge=1)
    destination: Optional[str] = None


class ReportView(ReportInput):
    project_id: str
    last_delivered_at: Optional[datetime]


class WorkloadUsageView(BaseModel):
    meter: Literal["ORCHESTRATED_WORKLOADS"] = METER_NAME
    project_id: str
    period: str
    workloads: int
    allowance: Optional[int]


class ChildHeartbeatView(BaseModel):
    project_id: str
    child_airflow_ref: str
    agent_id: str
    reported_at: datetime
    airflow_version: str
    executor: str
    triggerer_enabled: bool
    generic_dag_version: str
    paused_since: Optional[datetime] = None
    paused_reason: Optional[str] = None


class ChildAirflowHealthView(BaseModel):
    project_id: str
    child_airflow_ref: str
    status: ChildHealthStatus
    agent_id: Optional[str] = None
    reported_at: Optional[datetime] = None
    airflow_version: Optional[str] = None
    executor: Optional[str] = None
    triggerer_enabled: Optional[bool] = None
    generic_dag_version: Optional[str] = None
    paused_since: Optional[datetime] = None
    paused_reason: Optional[str] = None


class ChildAirflowHealthSummaryView(BaseModel):
    project_id: str
    evaluated_at: datetime
    stale_after_seconds: float
    healthy: int
    paused: int = 0
    stale: int
    unreported: int
    children: List[ChildAirflowHealthView]


def _environment_view(environment: TargetEnvironment) -> EnvironmentView:
    values = asdict(environment)
    values["serving_agents"] = list(environment.serving_agents)
    values["endpoints"] = dict(environment.endpoints)
    return EnvironmentView(**values)


def _agent_group_view(group: AgentGroup) -> AgentGroupView:
    return AgentGroupView(
        group_id=group.group_id,
        agents=list(group.agents),
        project_id=group.project_id,
        version=group.version,
    )


def _dataset_view(dataset: Dataset) -> DatasetView:
    return DatasetView(**asdict(dataset))


# Every payload carrying a tenant is turned into a domain object by one of the
# builders below, and each of them binds the tenant before doing so.
#
# The bind is here rather than in the nine endpoints that call them because a
# tenth endpoint is the failure mode. A per-endpoint check is a list somebody
# has to remember to add to, and forgetting is silent: the endpoint works, the
# object is stored, and the tenant is a claim again. A builder cannot be
# skipped — a route that wants a Dataset has to construct one — so the check
# sits where the type system already forces callers to pass through.
#
# `projects` is a required argument on each for the same reason. A default
# would let a new call site keep the old behaviour by omission, which is the
# thing being fixed.
def _dataset(
    payload: DatasetInput,
    project_id: str,
    projects,
    created_at: Optional[datetime] = None,
    bound_by: str = "",
) -> Dataset:
    projects.bind(project_id, payload.tenant_id, bound_by)
    now = datetime.now(timezone.utc)
    return Dataset(
        **payload.model_dump(),
        project_id=project_id,
        created_at=created_at or now,
        updated_at=now,
    )


def _dataset_version(
    payload: DatasetVersionInput,
    project_id: str,
    dataset_id: str,
    projects,
    bound_by: str = "",
) -> DatasetVersion:
    projects.bind(project_id, payload.tenant_id, bound_by)
    values = payload.model_dump()
    values["created_at"] = payload.created_at or datetime.now(timezone.utc)
    return DatasetVersion(**values, project_id=project_id, dataset_id=dataset_id)


def _artifact(
    payload: ArtifactInput, project_id: str, projects, bound_by: str = ""
) -> ArtifactReference:
    projects.bind(project_id, payload.tenant_id, bound_by)
    values = payload.model_dump()
    values["created_at"] = payload.created_at or datetime.now(timezone.utc)
    return ArtifactReference(**values, project_id=project_id)


def _evidence_event(
    payload: EvidenceEventInput, project_id: str, projects, bound_by: str = ""
) -> EvidenceEvent:
    projects.bind(project_id, payload.tenant_id, bound_by)
    values = payload.model_dump()
    values["occurred_at"] = payload.occurred_at or datetime.now(timezone.utc)
    return EvidenceEvent(**values, project_id=project_id)


def _ocds_profile(
    payload: OcdsProfileInput,
    project_id: str,
    dataset_id: str,
    projects,
    created_at: Optional[datetime] = None,
    bound_by: str = "",
) -> OcdsPublicationProfile:
    projects.bind(project_id, payload.tenant_id, bound_by)
    now = datetime.now(timezone.utc)
    return OcdsPublicationProfile(
        **payload.model_dump(),
        project_id=project_id,
        dataset_id=dataset_id,
        created_at=created_at or now,
        updated_at=now,
    )


def _business_calendar(payload: BusinessCalendarInput, version: int = 1) -> BusinessCalendar:
    try:
        return BusinessCalendar(
            calendar_id=payload.calendar_id,
            time_zone=payload.time_zone,
            working_weekdays=frozenset(payload.working_weekdays),
            holidays=frozenset(payload.holidays),
            additional_business_days=frozenset(payload.additional_business_days),
            version=version,
        )
    except (KeyError, ValueError) as error:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(error)) from error


def _business_calendar_view(calendar: BusinessCalendar, project_id: str) -> BusinessCalendarView:
    return BusinessCalendarView(
        calendar_id=calendar.calendar_id,
        time_zone=calendar.time_zone,
        working_weekdays=set(calendar.working_weekdays),
        holidays=set(calendar.holidays),
        additional_business_days=set(calendar.additional_business_days),
        project_id=project_id,
        version=calendar.version,
    )


def _target_environment(
    payload: EnvironmentInput,
    project_id: str,
    version: int = 1,
) -> TargetEnvironment:
    return TargetEnvironment(
        environment_id=payload.environment_id,
        name=payload.name,
        kind=payload.kind,
        project_id=project_id,
        region=payload.region,
        runtime_identity_ref=payload.runtime_identity_ref,
        serving_agents=tuple(payload.serving_agents),
        endpoints=dict(payload.endpoints),
        version=version,
    )


def _job_definition(payload: JobInput, project_id: str, version: int = 1) -> JobDefinition:
    try:
        extra_attributes = b64decode(payload.extra_attributes_base64, validate=True)
    except ValueError as error:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="extra_attributes_base64 must be valid base64",
        ) from error
    try:
        run_evidence.check_job(extra_attributes)
    except ValueError as error:
        raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(error)) from error
    launch = payload.launch_spec
    return JobDefinition(
        job_id=payload.job_id,
        name=payload.name,
        project_id=project_id,
        job_type=payload.job_type,
        launch_spec=LaunchSpec(
            runtime_type=launch.runtime_type,
            target_environment_ref=launch.target_environment_ref,
            execution_mode=launch.execution_mode,
            resources=RuntimeResources(**launch.resources.model_dump()),
            image=launch.image,
            entrypoint=launch.entrypoint,
            command=list(launch.command),
            args=list(launch.args),
            env=dict(launch.env),
            artifact_ref=launch.artifact_ref,
            target_ref=dict(launch.target_ref),
            runtime_identity_ref=launch.runtime_identity_ref,
        ),
        dependencies=tuple(payload.dependencies),
        priority=payload.priority,
        timeout_seconds=payload.timeout_seconds,
        recovery_policy=RecoveryPolicy(
            restart=payload.recovery_policy.restart,
            partial_rerun=payload.recovery_policy.partial_rerun,
            restart_exit_codes=tuple(payload.recovery_policy.restart_exit_codes),
            restart_error_contains=tuple(payload.recovery_policy.restart_error_contains),
            compensating_job_id=payload.recovery_policy.compensating_job_id,
            escalation_channels=tuple(payload.recovery_policy.escalation_channels),
        ),
        extra_attributes=extra_attributes,
        enabled=payload.enabled,
        version=version,
    )


def _note_repeatable(request: Request, before: Optional[JobDefinition], after: JobDefinition) -> None:
    """Have the operator audit log say who declared a job repeatable, or took
    that back: from then on a run of it can be sent again without a person.
    The log keeps no request bodies, so it goes with the path."""
    was = before is not None and run_evidence.is_repeatable(before.extra_attributes)
    now = run_evidence.is_repeatable(after.extra_attributes)
    if was != now:
        request.state.audit_note = "?repeatable={}".format("true" if now else "false")


def _job_view(job: JobDefinition) -> JobView:
    launch = asdict(job.launch_spec)
    launch["resources"] = asdict(job.launch_spec.resources)
    return JobView(
        job_id=job.job_id,
        name=job.name,
        project_id=job.project_id,
        job_type=job.job_type,
        launch_spec=launch,
        dependencies=list(job.dependencies),
        priority=job.priority,
        timeout_seconds=job.timeout_seconds,
        recovery_policy=RecoveryPolicyInput(
            restart=job.recovery_policy.restart,
            partial_rerun=job.recovery_policy.partial_rerun,
            restart_exit_codes=list(job.recovery_policy.restart_exit_codes),
            restart_error_contains=list(job.recovery_policy.restart_error_contains),
            compensating_job_id=job.recovery_policy.compensating_job_id,
            escalation_channels=list(job.recovery_policy.escalation_channels),
        ),
        extra_attributes_base64=b64encode(job.extra_attributes).decode("ascii"),
        enabled=job.enabled,
        version=job.version,
    )


def _scheduled_job(
    payload: ScheduleInput,
    project_id: str,
    job_id: str,
    registry: PostgresEnvironmentRegistry,
    projects,
    calendars: Optional[PostgresCalendarStore] = None,
    bound_by: str = "",
    job: Optional[JobDefinition] = None,
) -> ScheduledJob:
    # The one that matters most. A ScheduledJob's tenant_id is what the
    # dispatcher hands to TopicNames.work and TopicNames.control, so before
    # this it was the field that chose which tenant's topic a project's work
    # was published to.
    projects.bind(project_id, payload.tenant_id, bound_by)
    trigger = payload.time_trigger
    if trigger and calendars:
        for calendar_id in (
            trigger.business_calendar_id,
            trigger.include_calendar,
            trigger.exclude_calendar,
        ):
            if calendar_id:
                calendars.get(project_id, calendar_id)
    for dependency in payload.dependencies:
        if dependency.job_id == job_id and not dependency.cross_project:
            raise ValueError("schedule cannot depend on its own job")
        if dependency.group_id and dependency.group_id == payload.group_id:
            raise ValueError("schedule cannot depend on the group it belongs to")
        if dependency.project_id and not dependency.cross_project and dependency.project_id != project_id:
            # Accepting this stored a schedule whose declaration and behaviour
            # disagreed: it said it stayed inside its project, and the
            # scheduler evaluated it against the named one.
            raise ValueError(
                f"dependency names project {dependency.project_id!r} but is not "
                "marked cross_project; set cross_project or drop the project_id"
            )
        if dependency.job_id and not dependency.cross_project:
            registry.get_job(project_id, dependency.job_id)
    for action in payload.actions:
        if action.action_type is ActionType.SET_SIGNAL and not action.parameters.get("signal", "").strip():
            raise ValueError("SET_SIGNAL action requires signal parameter")
        if action.action_type is ActionType.NOTIFY and not action.parameters.get("channel", "").strip():
            raise ValueError("NOTIFY action requires channel parameter")
        if action.action_type is ActionType.FORCE_DOWNSTREAM:
            downstream_job_id = action.parameters.get("job_id", "").strip()
            if not downstream_job_id:
                raise ValueError("FORCE_DOWNSTREAM action requires job_id parameter")
            if downstream_job_id == job_id:
                raise ValueError("FORCE_DOWNSTREAM action cannot target its own job")
            registry.get_job(project_id, downstream_job_id)
    return ScheduledJob(
        tenant_id=payload.tenant_id,
        child_airflow_ref=payload.child_airflow_ref,
        environment_name=payload.environment_name,
        job=job if job is not None else registry.get_job(project_id, job_id),
        time_trigger=TimeTrigger(
            time_zone=trigger.time_zone,
            cron=trigger.cron,
            run_times=tuple(trigger.run_times),
            days_of_week=frozenset(trigger.days_of_week),
            months=frozenset(trigger.months),
            business_calendar_id=trigger.business_calendar_id,
            include_calendar=trigger.include_calendar,
            exclude_calendar=trigger.exclude_calendar,
            nth_business_day=trigger.nth_business_day,
        ) if trigger else None,
        dependencies=tuple(JobDependency(**item.model_dump()) for item in payload.dependencies),
        dependency_logic=payload.dependency_logic,
        event_triggers=tuple(
            EventTrigger(**item.model_dump())
            for item in ([payload.event_trigger] if payload.event_trigger else [])
            + list(payload.event_triggers)
        ),
        global_resource=ResourceRequirement(**payload.global_resource.model_dump())
        if payload.global_resource else None,
        local_trigger_details=dict(payload.local_trigger_details),
        actions=tuple(JobAction(**item.model_dump()) for item in payload.actions),
        group_id=payload.group_id,
        earliest_start=payload.earliest_start,
        latest_start=payload.latest_start,
        must_complete_by=payload.must_complete_by,
        misfire_policy=payload.misfire_policy,
    )


def _schedule_view(scheduled: ScheduledJob, version: int) -> ScheduleView:
    trigger = scheduled.time_trigger
    return ScheduleView(
        project_id=scheduled.job.project_id,
        job_id=scheduled.job.job_id,
        version=version,
        tenant_id=scheduled.tenant_id,
        child_airflow_ref=scheduled.child_airflow_ref,
        environment_name=scheduled.environment_name,
        time_trigger=asdict(trigger) if trigger else None,
        dependencies=[asdict(item) for item in scheduled.dependencies],
        dependency_logic=scheduled.dependency_logic,
        event_trigger=asdict(scheduled.event_trigger) if scheduled.event_trigger else None,
        event_triggers=[asdict(item) for item in scheduled.event_triggers],
        global_resource=asdict(scheduled.global_resource) if scheduled.global_resource else None,
        local_trigger_details=dict(scheduled.local_trigger_details),
        actions=[asdict(item) for item in scheduled.actions],
        group_id=scheduled.group_id,
        earliest_start=scheduled.earliest_start,
        latest_start=scheduled.latest_start,
        must_complete_by=scheduled.must_complete_by,
        misfire_policy=scheduled.misfire_policy,
    )



def _header_roles(request: Request) -> frozenset:
    """Roles for ARTIO_ORCHESTRA_AUTH_MODE=header, from X-Artio-Orchestra-Operator-Roles.

    Header mode takes the operator and the project from headers the caller
    writes, so taking roles from one as well is not a new piece of trust — it
    is the same piece, and the mode is documented as being for a network where
    something in front has already established who is calling. A deployment
    that wants roles it can verify uses jwt or jwks, where they come from a
    signed token.

    "operator" is always present so that the write role behaves exactly as it
    did before this header existed; the administrator role has to be named.
    """
    raw = request.headers.get("X-Artio-Orchestra-Operator-Roles", "")
    named = {part.strip() for part in raw.split(",") if part.strip()}

    return frozenset(named | {"operator"})


# ── which changes belong to an administrator ─────────────────────────────────
#
# The same split artio-ingest-api makes, in Artio Orchestra's terms. An administrator decides
# where jobs may run, which identity an environment may assume, how much
# concurrency a project has, and which days count as business days. Everybody
# else defines jobs, schedules them, requests runs and records governance
# evidence — the work.
#
# The test is not read against write. It is whether the change alters the
# behaviour of jobs somebody else wrote. Repointing an environment does;
# editing your own job does not.
#
# Reads are not listed. A read is already confined to the caller's projects by
# authorize_project, and an operator who may not change an environment still
# has to see which one their job runs in.
SETTINGS_ROUTES = frozenset({
    # Where work runs, and as whom.
    ("POST", "/projects/{project_id}/environments"),
    ("PUT", "/projects/{project_id}/environments/{environment_id}"),
    ("POST", "/projects/{project_id}/environments/{environment_id}/delegation-grants"),
    ("DELETE", "/projects/{project_id}/environments/{environment_id}/delegation-grants"),
    # Which Agents share a scheduling unit, and so a scheduler replica. It
    # moves other people's jobs between schedulers, so it is a setting.
    ("POST", "/projects/{project_id}/agent-groups"),
    ("PUT", "/projects/{project_id}/agent-groups/{group_id}"),
    ("DELETE", "/projects/{project_id}/agent-groups/{group_id}"),
    # How much of it may run at once.
    ("PUT", "/projects/{project_id}/resources/{resource}"),
    # When it runs. A business calendar is shared by every schedule that names
    # it, so changing one moves jobs their authors did not touch. That is the
    # same test as an environment, which is why it is here rather than with
    # the scheduling work it supports.
    ("POST", "/projects/{project_id}/calendars"),
    ("PUT", "/projects/{project_id}/calendars/{calendar_id}"),
    ("POST", "/projects/{project_id}/calendars/presets/{preset_id}"),
})


def settings_route(application, request: Request) -> bool:
    """Whether this request is one of the settings changes above.

    Matched against the registered path template rather than the concrete
    path. Middleware runs before routing, so request.url.path is
    /projects/finance/environments/prod-eks and not the template — asking the
    router which route matches is what turns one into the other, and matching
    templates is what lets a test assert the table describes the application.
    """
    # FULL matches only. Starlette also reports PARTIAL — the path matched and
    # the method did not — and taking the first of those meant the answer came
    # from whichever route happened to be registered first rather than from
    # the one that will actually serve the request. Every settings template
    # classifies correctly either way today, so this is not a live hole; it is
    # a classification that depends on registration order, which is not a
    # property anybody would notice changing.
    partial = None
    for route in application.routes:
        matches = getattr(route, "matches", None)
        if matches is None or not getattr(route, "path", None):
            continue
        match, _ = matches(request.scope)
        if match.name == "FULL":
            return (request.method.upper(), route.path) in SETTINGS_ROUTES
        if match.name == "PARTIAL" and partial is None:
            partial = route.path

    # No route serves this method on that path: a 405 the router is about to
    # produce. Classify on the path anyway rather than defaulting to "not a
    # setting", so a settings path cannot be probed with an odd verb to learn
    # whether it exists.
    if partial is not None:
        return (request.method.upper(), partial) in SETTINGS_ROUTES

    return False


def create_api(
    registry: Optional[PostgresEnvironmentRegistry] = None,
    schedules: Optional[PostgresScheduleStore] = None,
    states: Optional[PostgresSchedulerStateStore] = None,
    audits: Optional[PostgresAuditStore] = None,
    calendars: Optional[PostgresCalendarStore] = None,
    run_requests: Optional[PostgresRunRequestStore] = None,
    notifications: Optional[PostgresNotificationOutbox] = None,
    heartbeats: Optional[PostgresHeartbeatStore] = None,
    dispatch_outbox: Optional[PostgresDispatchOutbox] = None,
    retention_metrics: Optional[PostgresRetentionMetrics] = None,
    codec: Optional[ContractCodec] = None,
    readiness_checks: Optional[Mapping[str, Callable[[], object]]] = None,
    auth_mode: Optional[str] = None,
    authenticator: Optional[object] = None,
    datasets: Optional[PostgresDatasetRegistry] = None,
    evidence: Optional[PostgresEvidenceStore] = None,
    projects: Optional[PostgresProjectRegistry] = None,
    reports: Optional[PostgresReportStore] = None,
    workload_meter: Optional[PostgresWorkloadMeter] = None,
    impact_analyzer: Optional[Any] = None,
    trend_store: Optional[Any] = None,
    sla_predictor: Optional[Any] = None,
    bus_lag_source: Optional[Callable[[], str]] = None,
    agent_groups: Optional[PostgresAgentGroupStore] = None,
) -> FastAPI:
    # Authentication is configured before anything else is opened, so a
    # deployment that would serve forgeable identities fails on its
    # configuration rather than after connecting to its database.
    selected_auth_mode = (auth_mode or os.environ.get("ARTIO_ORCHESTRA_AUTH_MODE", "header")).lower()
    if selected_auth_mode not in {"header", "jwt", "jwks"}:
        raise ValueError("ARTIO_ORCHESTRA_AUTH_MODE must be header, jwt, or jwks")
    # Header mode believes the identity headers as written, so it accepts
    # them only from the proxies named here, and does not start without them.
    proxy_networks = (
        trusted_proxy_networks(os.environ.get(TRUSTED_PROXIES_ENV, ""))
        if selected_auth_mode == "header" else ()
    )
    supplied = (
        registry, schedules, states, audits, calendars, run_requests, notifications,
        heartbeats, dispatch_outbox, retention_metrics, datasets, evidence, projects,
        reports, workload_meter, trend_store, agent_groups,
    )
    # The database is opened only for stores the caller did not supply, so an
    # embedding that brings every store needs no DSN.
    storage = (
        MasterStorageConfiguration.from_environment(os.environ)
        if any(store is None for store in supplied)
        else None
    )
    if registry is None:
        registry = storage.registry()
    schedules = schedules or storage.schedules(registry)
    states = states or storage.states()
    audits = audits or storage.audits()
    calendars = calendars or storage.calendars()
    run_requests = run_requests or storage.run_requests()
    notifications = notifications or storage.notifications()
    heartbeats = heartbeats or storage.heartbeats()
    dispatch_outbox = dispatch_outbox or storage.dispatch_outbox()
    retention_metrics = retention_metrics or storage.retention_metrics()
    datasets = datasets or storage.datasets()
    evidence = evidence or storage.evidence()
    projects = projects or storage.projects()
    impact_analyzer = impact_analyzer or ImpactAnalyzer(evidence, datasets)
    trend_store = trend_store or storage.run_trends()
    sla_predictor = sla_predictor or QuantileSlaPredictor()
    reports = reports or storage.reports()
    workload_meter = workload_meter or storage.workload_meter()
    agent_groups = agent_groups or storage.agent_groups()
    repository_root = Path(
        os.environ.get("ARTIO_ORCHESTRA_REPOSITORY_ROOT", str(Path(__file__).resolve().parents[3]))
    )
    codec = codec or ContractCodec(repository_root)
    _admin_problem = admin_channel_problem(
        selected_auth_mode,
        os.environ.get("ARTIO_ORCHESTRA_OIDC_ISSUER", ""),
        os.environ.get("ARTIO_ORCHESTRA_OIDC_AUDIENCE", ""),
    )
    if _admin_problem:
        # Once, loudly, at startup rather than only on the request that is
        # refused: a deployment where nobody can change settings is confusing
        # from the caller's side and the cause is one environment variable.
        LOGGER.warning("settings changes are refused on this deployment: %s",
                       _admin_problem)
    if selected_auth_mode == "jwt":
        authenticator = authenticator or HmacJwtAuthenticator(
            secretenv.load("ARTIO_ORCHESTRA_OIDC_HMAC_SECRET"),
            issuer=os.environ.get("ARTIO_ORCHESTRA_OIDC_ISSUER") or None,
            audience=os.environ.get("ARTIO_ORCHESTRA_OIDC_AUDIENCE") or None,
        )
    elif selected_auth_mode == "jwks":
        authenticator = authenticator or JwksJwtAuthenticator(
            os.environ.get("ARTIO_ORCHESTRA_OIDC_JWKS_URL", ""),
            os.environ.get("ARTIO_ORCHESTRA_OIDC_ISSUER", ""),
            os.environ.get("ARTIO_ORCHESTRA_OIDC_AUDIENCE", ""),
            cache_seconds=int(os.environ.get("ARTIO_ORCHESTRA_OIDC_JWKS_CACHE_SECONDS", "300")),
            min_refresh_seconds=float(os.environ.get(
                "ARTIO_ORCHESTRA_OIDC_JWKS_MIN_REFRESH_SECONDS",
                str(JwksJwtAuthenticator.DEFAULT_MIN_REFRESH_SECONDS))),
            max_stale_seconds=JwksJwtAuthenticator.max_stale_seconds(os.environ.get(
                JwksJwtAuthenticator.MAX_STALE_VARIABLE,
                str(JwksJwtAuthenticator.DEFAULT_MAX_STALE_SECONDS))),
        )
    if os.environ.get("ARTIO_ORCHESTRA_JSON_LOGGING", "true").lower() == "true":
        configure_json_logging("artio-orchestra-master-api")
    heartbeat_stale_seconds = float(os.environ.get("ARTIO_ORCHESTRA_HEARTBEAT_STALE_SECONDS", "90"))
    if heartbeat_stale_seconds <= 0:
        raise ValueError("ARTIO_ORCHESTRA_HEARTBEAT_STALE_SECONDS must be positive")
    # Read once, here, rather than on each scrape: the secret is removed from
    # the environment once read, and a refused one should stop the API at
    # startup rather than blank a metric.
    metrics_bus_database = ""
    if bus_lag_source is None and (
        os.environ.get("ARTIO_ORCHESTRA_TRANSPORT", "kafka").strip().lower() == "postgres"
    ):
        metrics_bus_database = secretenv.load("ARTIO_ORCHESTRA_BUS_DATABASE", dsn=True)
    application = FastAPI(title="Artio Orchestra Master API", version="1.8.1")
    checks = readiness_checks or {
        "registry": lambda: registry.list_for_project("__artio_orchestra_health__"),
        "schedules": lambda: tuple(schedules.scheduled_jobs()),
        "state": lambda: states.list_runs("__artio_orchestra_health__", 1),
        "audit": lambda: audits.list_for_project("__artio_orchestra_health__", 1),
        "calendars": lambda: calendars.list_for_project("__artio_orchestra_health__"),
        "run_requests": lambda: run_requests.list_for_project("__artio_orchestra_health__", 1),
        "notifications": lambda: notifications.list_for_project("__artio_orchestra_health__", 1),
        "heartbeats": lambda: heartbeats.list_for_project("__artio_orchestra_health__"),
        "datasets": lambda: datasets.list_for_project("__artio_orchestra_health__"),
        "evidence": lambda: evidence.list_events("__artio_orchestra_health__"),
    }

    @application.get("/health/live", include_in_schema=False)
    def live():
        return {"status": "live"}

    @application.get("/health/ready", include_in_schema=False)
    def ready():
        failed = []
        for name, check in checks.items():
            try:
                check()
            except Exception:
                failed.append(name)
        if failed:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail={"status": "not-ready", "failed": sorted(failed)},
            )
        return {"status": "ready"}

    @application.get("/metrics", include_in_schema=False)
    def metrics():
        body = retention_metrics.prometheus()
        # The OIDC key set's age (jwks mode): how long a revoked key can still
        # be trusted is visible, not only configured.
        key_set_metrics = getattr(authenticator, "prometheus", None)
        if callable(key_set_metrics):
            extra = key_set_metrics()
            body = "{}\n{}".format(body.rstrip("\n"), extra) if body else extra
        lag_source = bus_lag_source
        if lag_source is None and metrics_bus_database:
            from artio_orchestra_kafka.postgres_bus import bus_lag_prometheus

            lag_source = lambda: bus_lag_prometheus(metrics_bus_database)  # noqa: E731
        if lag_source is not None:
            try:
                lag_lines = lag_source()
            except Exception:
                lag_lines = ""
            if lag_lines:
                body = "{}\n{}".format(body.rstrip("\n"), lag_lines) if body else lag_lines
        return PlainTextResponse(
            body,
            media_type="text/plain; version=0.0.4",
        )

    # The identity issuer's public half: what AWS, Google and Entra fetch to
    # verify the tokens Orchestra signs for runs. Served only when configured,
    # from public keys alone; the signing key never reaches this process.
    identity_documents = _identity_issuer_documents(os.environ)
    if identity_documents is not None:
        discovery_body, jwks_body = identity_documents

        @application.get(DISCOVERY_PATH, include_in_schema=False)
        def identity_discovery():
            return JSONResponse(discovery_body, headers={"Cache-Control": "public, max-age=300"})

        @application.get(JWKS_PATH, include_in_schema=False)
        def identity_jwks():
            return JSONResponse(jwks_body, headers={"Cache-Control": "public, max-age=300"})

    def request_principal(request: Request) -> Principal:
        if selected_auth_mode in {"jwt", "jwks"}:
            return authenticator.authenticate(request.headers.get("authorization", ""))
        # The address checked is the one the ASGI server reports as the peer.
        # Uvicorn rewrites it from X-Forwarded-For only when the connection
        # comes from FORWARDED_ALLOW_IPS (default 127.0.0.1); the chart and
        # the image turn that off so the check sees the real peer.
        peer = request.client.host if request.client is not None else None
        if not peer_is_trusted(peer, proxy_networks):
            raise AuthenticationError(
                "identity headers are accepted only from a trusted proxy; "
                "this connection's address is not in {}".format(TRUSTED_PROXIES_ENV)
            )
        subject = request.headers.get("X-Artio-Orchestra-Operator-ID", "").strip()
        project = request.headers.get("X-Artio-Orchestra-Project-ID", "").strip()
        return Principal(subject, frozenset({project}) if project else frozenset(),
                         _header_roles(request), {})

    @application.middleware("http")
    async def authenticate_requests(request: Request, call_next):
        if request.url.path in {
            "/health/live", "/health/ready", "/metrics", "/ui-config.js", DISCOVERY_PATH, JWKS_PATH,
        } or (
            request.url.path.startswith("/assets/")
        ):
            return await call_next(request)
        try:
            if selected_auth_mode in {"jwt", "jwks"}:
                # Off the event loop: verifying a token can fetch the JWKS
                # (blocking I/O) and checks an RSA signature, neither of which
                # may stall every other request.
                request.state.principal = await run_in_threadpool(request_principal, request)
            else:
                request.state.principal = request_principal(request)
            return await call_next(request)
        except AuthenticationError as error:
            return JSONResponse(status_code=status.HTTP_401_UNAUTHORIZED, content={"detail": str(error)})

    @application.middleware("http")
    async def trace_requests(request: Request, call_next):
        context = new_trace_context(request.headers.get("traceparent"))
        token = set_trace_context(context)
        request.state.trace_id = context.trace_id
        try:
            response = await call_next(request)
            response.headers["traceparent"] = context.traceparent
            retention_metrics.record_api_request(
                request.method, response.status_code, datetime.now(timezone.utc)
            )
            return response
        finally:
            reset_trace_context(token)

    @application.middleware("http")
    async def audit_mutations(request: Request, call_next):
        if request.method not in {"POST", "PUT", "PATCH", "DELETE"}:
            return await call_next(request)
        if not hasattr(request.state, "principal"):
            try:
                request.state.principal = request_principal(request)
            except AuthenticationError as error:
                return JSONResponse(status_code=status.HTTP_401_UNAUTHORIZED, content={"detail": str(error)})
        request_id = request.headers.get("X-Request-ID", str(uuid4()))
        request.state.request_id = request_id
        principal = getattr(request.state, "principal", None)
        operator_id = principal.subject if principal is not None else ""
        project_id = request.headers.get("X-Artio-Orchestra-Project-ID", "").strip()
        if principal is not None and selected_auth_mode in {"jwt", "jwks"}:
            project_id = next(iter(principal.projects), "")
        if not operator_id or not principal.can_mutate():
            response = JSONResponse(
                status_code=status.HTTP_403_FORBIDDEN if operator_id else status.HTTP_401_UNAUTHORIZED,
                content={"detail": "authenticated operator with write role is required"},
            )
        elif settings_route(application, request) and (
            admin_channel_problem(
                selected_auth_mode,
                os.environ.get("ARTIO_ORCHESTRA_OIDC_ISSUER", ""),
                os.environ.get("ARTIO_ORCHESTRA_OIDC_AUDIENCE", ""),
            ) or not principal.is_admin()
        ):
            # Checked here, with the write role, because this is the one place
            # every mutation already passes through — and because a request
            # refused for role still belongs in the audit line below. An
            # operator who tried to repoint a production environment is
            # something the audit trail should carry, not something that
            # vanishes because it did not succeed.
            problem = admin_channel_problem(
                selected_auth_mode,
                os.environ.get("ARTIO_ORCHESTRA_OIDC_ISSUER", ""),
                os.environ.get("ARTIO_ORCHESTRA_OIDC_AUDIENCE", ""),
            )
            response = JSONResponse(
                status_code=status.HTTP_403_FORBIDDEN,
                content={"detail": (
                    "changing settings requires the {!r} role".format(admin_role())
                    if not problem else
                    "changing settings is not available on this deployment: " + problem
                )},
            )
        else:
            try:
                response = await call_next(request)
            except Exception:
                audits.record(
                    request_id, operator_id, project_id, request.method,
                    request.url.path, status.HTTP_500_INTERNAL_SERVER_ERROR,
                )
                raise
        LOGGER.info(
            "mutation request completed",
            extra={
                "service": "master-api",
                "project_id": project_id,
                "request_id": request_id,
            },
        )
        audits.record(
            request_id,
            operator_id,
            project_id,
            request.method,
            request.url.path + getattr(request.state, "audit_note", ""),
            response.status_code,
        )
        response.headers["X-Request-ID"] = request_id
        return response

    def operator_id(request: Request) -> str:
        """Who is making this request, for the project-tenant binding's record.

        A project's tenant is fixed by the first request that names one, and
        that request is not authenticated as belonging to any tenant — nothing
        in a Principal says which one it speaks for. So the useful thing to
        keep is who made the assertion, which is what this supplies.
        """
        principal = getattr(request.state, "principal", None)

        return principal.subject if principal is not None else ""

    def authorize_project(
        request: Request,
        project_id: str,
        operator_project_id: Optional[str] = Header(default=None, alias="X-Artio-Orchestra-Project-ID"),
    ) -> str:
        principal = getattr(request.state, "principal", None)
        if principal is None or not principal.can_access_project(project_id):
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="project access denied")
        if selected_auth_mode == "header" and operator_project_id != project_id:
            raise HTTPException(status_code=status.HTTP_403_FORBIDDEN, detail="project access denied")
        return project_id

    @application.get("/projects/{project_id}/runs/{correlation_id}/impact")
    def analyze_run_impact(
        request: Request,
        correlation_id: str,
        max_depth: int = Query(default=5, ge=1, le=10),
        project_id: str = Depends(authorize_project),
    ):
        principal = request.state.principal
        return asdict(impact_analyzer.analyze(
            project_id,
            correlation_id,
            principal.projects,
            max_depth=max_depth,
        ))

    @application.get("/projects/{project_id}/jobs/{job_id}/sla-prediction")
    def predict_job_sla(
        job_id: str,
        started_at: datetime,
        input_volume: float = Query(ge=0),
        upstream_completion_ms: float = Query(ge=0),
        project_id: str = Depends(authorize_project),
    ):
        return asdict(sla_predictor.predict(
            trend_store.sla_observations(project_id, job_id),
            started_at,
            input_volume,
            upstream_completion_ms,
        ))

    @application.get("/projects/{project_id}/jobs/{job_id}/sla-backtest")
    def backtest_job_sla(
        job_id: str,
        project_id: str = Depends(authorize_project),
    ):
        return asdict(sla_predictor.backtest(
            trend_store.sla_observations(project_id, job_id)
        ))

    @application.get(
        "/projects/{project_id}/governance/artifacts",
        response_model=List[ArtifactView],
    )
    def list_artifacts(
        producer_run_id: Optional[str] = None,
        project_id: str = Depends(authorize_project),
    ):
        return [
            ArtifactView(**asdict(item))
            for item in evidence.list_artifacts(project_id, producer_run_id)
        ]

    @application.post(
        "/projects/{project_id}/governance/artifacts",
        response_model=ArtifactView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_artifact(
        payload: ArtifactInput,
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        try:
            return ArtifactView(**asdict(evidence.register_artifact(
                _artifact(payload, project_id, projects, bound_by))))
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get(
        "/projects/{project_id}/governance/evidence",
        response_model=List[EvidenceEventView],
    )
    def list_evidence(
        correlation_id: Optional[str] = None,
        native_run_id: Optional[str] = None,
        project_id: str = Depends(authorize_project),
    ):
        return [
            EvidenceEventView(**asdict(item))
            for item in evidence.list_events(project_id, correlation_id, native_run_id)
        ]

    @application.post(
        "/projects/{project_id}/governance/evidence",
        response_model=EvidenceEventView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_evidence(
        payload: EvidenceEventInput,
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        try:
            event = evidence.append_event(
                _evidence_event(payload, project_id, projects, bound_by),
                dataset_registry=datasets,
            )
            return EvidenceEventView(**asdict(event))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get(
        "/projects/{project_id}/governance/openlineage",
        response_model=List[Dict[str, Any]],
    )
    def list_openlineage_events(
        run_id: Optional[str] = None,
        job_namespace: Optional[str] = None,
        job_name: Optional[str] = None,
        project_id: str = Depends(authorize_project),
    ):
        return evidence.list_openlineage_events(
            project_id,
            run_id=run_id,
            job_namespace=job_namespace,
            job_name=job_name,
        )

    @application.post(
        "/projects/{project_id}/governance/openlineage",
        response_model=Dict[str, Any],
        status_code=status.HTTP_201_CREATED,
    )
    def create_openlineage_event(
        payload: OpenLineageRunEventInput,
        project_id: str = Depends(authorize_project),
    ):
        event = payload.model_dump(mode="json", by_alias=True)
        try:
            return evidence.append_openlineage_event(project_id, event)
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    def validate_ocds_mapping_artifacts(profile: OcdsPublicationProfile) -> None:
        for artifact_id in (
            profile.field_mapping_artifact_id,
            profile.codelist_mapping_artifact_id,
        ):
            artifact = evidence.get_artifact(profile.project_id, artifact_id)
            if artifact.tenant_id != profile.tenant_id:
                raise ValueError("OCDS mapping artifact tenant does not match profile")

    @application.get(
        "/projects/{project_id}/datasets/{dataset_id}/ocds-profile",
        response_model=OcdsProfileView,
    )
    def get_ocds_profile(
        dataset_id: str,
        project_id: str = Depends(authorize_project),
    ):
        try:
            return OcdsProfileView(**asdict(datasets.get_ocds_profile(project_id, dataset_id)))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error

    @application.post(
        "/projects/{project_id}/datasets/{dataset_id}/ocds-profile",
        response_model=OcdsProfileView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_ocds_profile(
        dataset_id: str,
        payload: OcdsProfileInput,
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        try:
            profile = _ocds_profile(payload, project_id, dataset_id, projects,
                                    bound_by=bound_by)
            validate_ocds_mapping_artifacts(profile)
            return OcdsProfileView(**asdict(datasets.register_ocds_profile(profile)))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.put(
        "/projects/{project_id}/datasets/{dataset_id}/ocds-profile",
        response_model=OcdsProfileView,
    )
    def update_ocds_profile(
        dataset_id: str,
        payload: OcdsProfileInput,
        expected_version: int = Query(ge=1),
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        try:
            current = datasets.get_ocds_profile(project_id, dataset_id)
            profile = _ocds_profile(
                payload,
                project_id,
                dataset_id,
                projects,
                created_at=current.created_at,
                bound_by=bound_by,
            )
            validate_ocds_mapping_artifacts(profile)
            updated = datasets.update_ocds_profile(profile, expected_version)
            return OcdsProfileView(**asdict(updated))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get(
        "/projects/{project_id}/datasets",
        response_model=List[DatasetView],
    )
    def list_datasets(project_id: str = Depends(authorize_project)):
        return [_dataset_view(item) for item in datasets.list_for_project(project_id)]

    @application.post(
        "/projects/{project_id}/datasets",
        response_model=DatasetView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_dataset(
        payload: DatasetInput,
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        try:
            return _dataset_view(datasets.register(
                _dataset(payload, project_id, projects, bound_by=bound_by)))
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get(
        "/projects/{project_id}/datasets/{dataset_id}",
        response_model=DatasetView,
    )
    def get_dataset(dataset_id: str, project_id: str = Depends(authorize_project)):
        try:
            return _dataset_view(datasets.get(project_id, dataset_id))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error

    @application.put(
        "/projects/{project_id}/datasets/{dataset_id}",
        response_model=DatasetView,
    )
    def update_dataset(
        dataset_id: str,
        payload: DatasetInput,
        expected_version: int = Query(ge=1),
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        if payload.dataset_id != dataset_id:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="dataset ID mismatch")
        try:
            current = datasets.get(project_id, dataset_id)
            updated = datasets.update(
                _dataset(payload, project_id, projects,
                         created_at=current.created_at, bound_by=bound_by),
                expected_version,
            )
            return _dataset_view(updated)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get(
        "/projects/{project_id}/datasets/{dataset_id}/versions",
        response_model=List[DatasetVersionView],
    )
    def list_dataset_versions(
        dataset_id: str,
        project_id: str = Depends(authorize_project),
    ):
        try:
            return [
                DatasetVersionView(**asdict(item))
                for item in datasets.list_versions(project_id, dataset_id)
            ]
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error

    @application.post(
        "/projects/{project_id}/datasets/{dataset_id}/versions",
        response_model=DatasetVersionView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_dataset_version(
        dataset_id: str,
        payload: DatasetVersionInput,
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        try:
            version = datasets.record_version(
                _dataset_version(payload, project_id, dataset_id, projects, bound_by))
            return DatasetVersionView(**asdict(version))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get(
        "/projects/{project_id}/calendars",
        response_model=List[BusinessCalendarView],
    )
    def list_calendars(project_id: str = Depends(authorize_project)):
        return [
            _business_calendar_view(calendar, project_id)
            for calendar in calendars.list_for_project(project_id)
        ]

    @application.post(
        "/projects/{project_id}/calendars",
        response_model=BusinessCalendarView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_calendar(
        payload: BusinessCalendarInput,
        project_id: str = Depends(authorize_project),
    ):
        try:
            calendar = calendars.create(project_id, _business_calendar(payload))
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return _business_calendar_view(calendar, project_id)

    @application.get("/calendar-presets")
    def list_calendar_presets():
        return preset_summaries()

    @application.post(
        "/projects/{project_id}/calendars/presets/{preset_id}",
        response_model=BusinessCalendarView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_calendar_from_preset(
        preset_id: str,
        payload: CalendarPresetInput,
        project_id: str = Depends(authorize_project),
    ):
        requested = payload.preset_id or preset_id
        if requested != preset_id:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="preset_id in body must match the URL",
            )
        try:
            calendar = preset_calendar(
                requested, payload.years, calendar_id=payload.calendar_id or None
            )
        except PresetError as error:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(error)) from error
        try:
            stored = calendars.create(project_id, calendar)
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return _business_calendar_view(stored, project_id)

    @application.get(
        "/projects/{project_id}/calendars/{calendar_id}",
        response_model=BusinessCalendarView,
    )
    def get_calendar(calendar_id: str, project_id: str = Depends(authorize_project)):
        try:
            return _business_calendar_view(calendars.get(project_id, calendar_id), project_id)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error

    @application.put(
        "/projects/{project_id}/calendars/{calendar_id}",
        response_model=BusinessCalendarView,
    )
    def update_calendar(
        calendar_id: str,
        payload: BusinessCalendarInput,
        expected_version: int = Query(ge=1),
        project_id: str = Depends(authorize_project),
    ):
        if payload.calendar_id != calendar_id:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="calendar ID mismatch")
        try:
            current = calendars.get(project_id, calendar_id)
            updated = calendars.update(
                project_id,
                _business_calendar(payload, current.version),
                expected_version,
            )
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return _business_calendar_view(updated, project_id)

    @application.get(
        "/projects/{project_id}/environments",
        response_model=List[EnvironmentView],
    )
    def list_environments(project_id: str = Depends(authorize_project)):
        return [_environment_view(item) for item in registry.list_for_project(project_id)]

    @application.get(
        "/projects/{project_id}/child-airflows/heartbeats",
        response_model=List[ChildHeartbeatView],
    )
    def list_child_heartbeats(project_id: str = Depends(authorize_project)):
        return [ChildHeartbeatView(**asdict(item)) for item in heartbeats.list_for_project(project_id)]

    @application.get(
        "/projects/{project_id}/child-airflows/health",
        response_model=ChildAirflowHealthSummaryView,
    )
    def child_airflow_health(project_id: str = Depends(authorize_project)):
        evaluated_at = datetime.now(timezone.utc)
        child_refs = {
            scheduled.child_airflow_ref
            for scheduled in schedules.scheduled_jobs()
            if scheduled.job.project_id == project_id
        }
        children = heartbeats.health_for_project(
            project_id,
            child_refs,
            evaluated_at,
            timedelta(seconds=heartbeat_stale_seconds),
        )
        counts = {status: 0 for status in ChildHealthStatus}
        for child in children:
            counts[child.status] += 1
        return ChildAirflowHealthSummaryView(
            project_id=project_id,
            evaluated_at=evaluated_at,
            stale_after_seconds=heartbeat_stale_seconds,
            healthy=counts[ChildHealthStatus.HEALTHY],
            paused=counts[ChildHealthStatus.PAUSED],
            stale=counts[ChildHealthStatus.STALE],
            unreported=counts[ChildHealthStatus.UNREPORTED],
            children=[ChildAirflowHealthView(**asdict(item)) for item in children],
        )

    @application.post(
        "/projects/{project_id}/environments",
        response_model=EnvironmentView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_environment(
        payload: EnvironmentInput,
        project_id: str = Depends(authorize_project),
    ):
        environment = _target_environment(payload, project_id)
        try:
            registry.register(environment)
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return _environment_view(registry.get(environment.environment_id))

    @application.get(
        "/projects/{project_id}/environments/{environment_id}",
        response_model=EnvironmentView,
    )
    def get_environment(
        environment_id: str,
        project_id: str = Depends(authorize_project),
    ):
        try:
            environment = registry.get(environment_id)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        if environment.project_id != project_id:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="environment not found")
        return _environment_view(environment)

    @application.put(
        "/projects/{project_id}/environments/{environment_id}",
        response_model=EnvironmentView,
    )
    def update_environment(
        environment_id: str,
        payload: EnvironmentInput,
        expected_version: int = Query(ge=1),
        project_id: str = Depends(authorize_project),
    ):
        if payload.environment_id != environment_id:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="environment ID mismatch")
        try:
            current = registry.get(environment_id)
            if current.project_id != project_id:
                raise KeyError(environment_id)
            updated = registry.update(
                _target_environment(payload, project_id, current.version),
                expected_version,
            )
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="environment not found") from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return _environment_view(updated)

    @application.get(
        "/projects/{project_id}/agent-groups",
        response_model=List[AgentGroupView],
    )
    def list_agent_groups(project_id: str = Depends(authorize_project)):
        return [_agent_group_view(group) for group in agent_groups.list_for_project(project_id)]

    @application.post(
        "/projects/{project_id}/agent-groups",
        response_model=AgentGroupView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_agent_group(payload: AgentGroupInput, project_id: str = Depends(authorize_project)):
        try:
            group = AgentGroup(payload.group_id, project_id, tuple(payload.agents))
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(error)) from error
        try:
            return _agent_group_view(agent_groups.create(group))
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get(
        "/projects/{project_id}/agent-groups/{group_id}",
        response_model=AgentGroupView,
    )
    def get_agent_group(group_id: str, project_id: str = Depends(authorize_project)):
        try:
            return _agent_group_view(agent_groups.get(project_id, group_id))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="agent group not found") from error

    @application.put(
        "/projects/{project_id}/agent-groups/{group_id}",
        response_model=AgentGroupView,
    )
    def update_agent_group(
        group_id: str,
        payload: AgentGroupInput,
        expected_version: int = Query(ge=1),
        project_id: str = Depends(authorize_project),
    ):
        if payload.group_id != group_id:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="agent group ID mismatch")
        try:
            group = AgentGroup(group_id, project_id, tuple(payload.agents))
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(error)) from error
        try:
            return _agent_group_view(agent_groups.update(group, expected_version))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="agent group not found") from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.delete(
        "/projects/{project_id}/agent-groups/{group_id}",
        status_code=status.HTTP_204_NO_CONTENT,
    )
    def delete_agent_group(
        group_id: str,
        expected_version: int = Query(ge=1),
        project_id: str = Depends(authorize_project),
    ) -> None:
        try:
            agent_groups.delete(project_id, group_id, expected_version)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="agent group not found") from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get("/projects/{project_id}/jobs", response_model=List[JobView])
    def list_jobs(project_id: str = Depends(authorize_project)):
        return [_job_view(item) for item in registry.list_jobs(project_id)]

    @application.post(
        "/projects/{project_id}/jobs",
        response_model=JobView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_job(request: Request, payload: JobInput, project_id: str = Depends(authorize_project)):
        try:
            job = _job_definition(payload, project_id)
            _note_repeatable(request, None, job)
            registry.register_job(job)
        except ValueError as error:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=str(error),
            ) from error
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return _job_view(registry.get_job(project_id, job.job_id))

    @application.get("/projects/{project_id}/jobs/{job_id}", response_model=JobView)
    def get_job(job_id: str, project_id: str = Depends(authorize_project)):
        try:
            return _job_view(registry.get_job(project_id, job_id))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error

    @application.put("/projects/{project_id}/jobs/{job_id}", response_model=JobView)
    def update_job(
        request: Request,
        job_id: str,
        payload: JobInput,
        expected_version: int = Query(ge=1),
        project_id: str = Depends(authorize_project),
    ):
        if payload.job_id != job_id:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="job ID mismatch")
        try:
            current = registry.get_job(project_id, job_id)
            job = _job_definition(payload, project_id, current.version)
            _note_repeatable(request, current, job)
            updated = registry.update_job(job, expected_version)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return _job_view(updated)

    @application.post(
        "/projects/{project_id}/environments/{environment_id}/delegation-grants",
        status_code=status.HTTP_204_NO_CONTENT,
    )
    def grant_identity(
        environment_id: str,
        payload: IdentityGrantInput,
        project_id: str = Depends(authorize_project),
    ) -> None:
        try:
            registry.grant_identity(environment_id, project_id, payload.identity_ref)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.delete(
        "/projects/{project_id}/environments/{environment_id}/delegation-grants",
        status_code=status.HTTP_204_NO_CONTENT,
    )
    def revoke_identity(
        environment_id: str,
        identity_ref: str = Query(min_length=1),
        project_id: str = Depends(authorize_project),
    ) -> None:
        try:
            environment = registry.get(environment_id)
            if environment.project_id != project_id:
                raise KeyError(environment_id)
            registry.revoke_identity(environment_id, identity_ref)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail="environment not found") from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get("/projects/{project_id}/schedules", response_model=List[ScheduleView])
    def list_schedules(project_id: str = Depends(authorize_project)):
        return [
            _schedule_view(item, schedules.version(project_id, item.job.job_id))
            for item in schedules.scheduled_jobs()
            if item.job.project_id == project_id
        ]

    @application.post(
        "/projects/{project_id}/jobs/{job_id}/schedule",
        response_model=ScheduleView,
        status_code=status.HTTP_201_CREATED,
    )
    def create_schedule(
        job_id: str,
        payload: ScheduleInput,
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        try:
            scheduled = _scheduled_job(payload, project_id, job_id, registry,
                                       projects, calendars, bound_by)
            schedules.register(scheduled)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return _schedule_view(scheduled, 1)

    @application.get(
        "/projects/{project_id}/jobs/{job_id}/schedule",
        response_model=ScheduleView,
    )
    def get_schedule(job_id: str, project_id: str = Depends(authorize_project)):
        try:
            return _schedule_view(
                schedules.get(project_id, job_id),
                schedules.version(project_id, job_id),
            )
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error

    @application.put(
        "/projects/{project_id}/jobs/{job_id}/schedule",
        response_model=ScheduleView,
    )
    def update_schedule(
        job_id: str,
        payload: ScheduleInput,
        expected_version: int = Query(ge=1),
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        try:
            scheduled = _scheduled_job(payload, project_id, job_id, registry,
                                       projects, calendars, bound_by)
            version = schedules.update(scheduled, expected_version)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return _schedule_view(scheduled, version)

    @application.delete(
        "/projects/{project_id}/jobs/{job_id}/schedule",
        status_code=status.HTTP_204_NO_CONTENT,
    )
    def delete_schedule(
        job_id: str,
        expected_version: int = Query(ge=1),
        project_id: str = Depends(authorize_project),
    ) -> None:
        try:
            schedules.delete(project_id, job_id, expected_version)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    def _registration_view(project_id: str, job_id: str) -> RegistrationView:
        try:
            job = _job_view(registry.get_job(project_id, job_id))
        except KeyError:
            job = None
        try:
            scheduled = schedules.get(project_id, job_id)
            schedule = _schedule_view(scheduled, schedules.version(project_id, job_id))
            registration_id = schedules.registration_id(project_id, job_id)
        except KeyError:
            schedule, registration_id = None, None
        return RegistrationView(
            job=job,
            schedule=schedule,
            registration_id=registration_id,
            inflight=states.inflight(project_id, job_id),
        )

    @application.get(
        "/projects/{project_id}/jobs/{job_id}/registration",
        response_model=RegistrationView,
    )
    def get_registration(job_id: str, project_id: str = Depends(authorize_project)):
        """The job and its schedule as one view. A job or schedule that does
        not exist is null rather than a 404, so a 404 here means only that
        this Orchestra has no such endpoint."""
        return _registration_view(project_id, job_id)

    @application.put(
        "/projects/{project_id}/jobs/{job_id}/registration",
        response_model=RegistrationView,
    )
    def put_registration(
        request: Request,
        job_id: str,
        payload: RegistrationInput,
        project_id: str = Depends(authorize_project),
        bound_by: str = Depends(operator_id),
    ):
        """Create or update a job and its schedule in one transaction.

        Each is compared at the version given (absent: it must not exist
        yet) and both are written, or neither is: a schedule refused leaves
        the job as it was. A conflict or a refusal is a 409 and changes
        nothing. ``registration_id`` is kept with the schedule; a caller that
        lost the response reads it back here to learn whether its change holds.
        """
        if payload.job.job_id != job_id:
            raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail="job ID mismatch")
        try:
            job = _job_definition(payload.job, project_id)
            try:
                current = registry.get_job(project_id, job_id)
            except KeyError:
                current = None
            _note_repeatable(request, current, job)
            scheduled = _scheduled_job(payload.schedule, project_id, job_id, registry,
                                       projects, calendars, bound_by, job=job)
            schedules.register_pair(
                job,
                payload.expected_job_version,
                scheduled,
                payload.expected_schedule_version,
                payload.registration_id,
            )
        except (KeyError, ValueError) as error:
            # No 404: a 404 from this path means the endpoint does not exist.
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=str(error.args[0] if isinstance(error, KeyError) and error.args else error),
            ) from error
        return _registration_view(project_id, job_id)

    @application.post(
        "/projects/{project_id}/events/{event_key}",
        response_model=EventView,
        status_code=status.HTTP_202_ACCEPTED,
    )
    def record_event(
        event_key: str,
        payload: EventInput,
        project_id: str = Depends(authorize_project),
    ):
        try:
            occurrence_id = states.record_event(
                project_id,
                event_key,
                payload.occurrence_id,
                payload.occurred_at,
            )
        except ValueError as error:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=str(error),
            ) from error
        return EventView(
            project_id=project_id,
            event_key=event_key,
            occurrence_id=occurrence_id,
        )

    @application.get(
        "/projects/{project_id}/events",
        response_model=List[ActiveEventView],
    )
    def list_active_events(project_id: str = Depends(authorize_project)):
        return [
            ActiveEventView(
                project_id=project_id,
                event_key=event_key,
                occurrence_id=occurrence_id,
                occurred_at=occurred_at,
            )
            for event_key, occurrence_id, occurred_at in states.list_active_events(project_id)
        ]

    @application.put(
        "/projects/{project_id}/resources/{resource}",
        response_model=ResourceCapacityView,
    )
    def set_resource_capacity(
        resource: str,
        payload: ResourceCapacityInput,
        project_id: str = Depends(authorize_project),
    ):
        try:
            states.set_resource_capacity(project_id, resource, payload.capacity)
            capacity, available = states.resource_capacity(project_id, resource)
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error
        return ResourceCapacityView(
            project_id=project_id,
            resource=resource,
            capacity=capacity,
            available=available,
        )

    @application.get(
        "/projects/{project_id}/resources",
        response_model=List[ResourceCapacityView],
    )
    def list_resource_capacities(project_id: str = Depends(authorize_project)):
        return [
            ResourceCapacityView(
                project_id=project_id,
                resource=resource,
                capacity=capacity,
                available=available,
            )
            for resource, capacity, available in states.list_resource_capacities(project_id)
        ]

    @application.get(
        "/projects/{project_id}/resources/{resource}",
        response_model=ResourceCapacityView,
    )
    def get_resource_capacity(
        resource: str,
        project_id: str = Depends(authorize_project),
    ):
        try:
            capacity, available = states.resource_capacity(project_id, resource)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        return ResourceCapacityView(
            project_id=project_id,
            resource=resource,
            capacity=capacity,
            available=available,
        )

    @application.get(
        "/projects/{project_id}/audit",
        response_model=List[AuditView],
    )
    def list_audit_records(
        limit: int = Query(default=100, ge=1, le=1000),
        project_id: str = Depends(authorize_project),
    ):
        return [AuditView(**asdict(record)) for record in audits.list_for_project(project_id, limit)]

    @application.get(
        "/projects/{project_id}/notifications",
        response_model=List[NotificationView],
    )
    def list_notifications(
        limit: int = Query(default=100, ge=1, le=1000),
        project_id: str = Depends(authorize_project),
    ):
        return [
            NotificationView(**asdict(record))
            for record in notifications.list_for_project(project_id, limit)
        ]

    @application.get("/projects/{project_id}/runs", response_model=List[RunView])
    def list_runs(
        limit: int = Query(default=100, ge=1, le=1000),
        job_id: Optional[str] = Query(default=None),
        project_id: str = Depends(authorize_project),
    ):
        return [
            RunView(**asdict(record))
            for record in states.list_runs(project_id, limit, job_id=job_id)
        ]

    @application.put(
        "/projects/{project_id}/reports/{report_id}",
        response_model=ReportView,
    )
    def put_report(
        report_id: str,
        payload: ReportInput,
        project_id: str = Depends(authorize_project),
    ):
        if payload.report_id != report_id:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="report_id must match the URL",
            )
        try:
            report = ReportDefinition(
                report_id=payload.report_id,
                project_id=project_id,
                name=payload.name,
                columns=tuple(payload.columns),
                output_format=payload.output_format,
                job_id=payload.job_id,
                status=payload.status.value if payload.status else None,
                delivery_interval_minutes=payload.delivery_interval_minutes,
                destination=payload.destination,
            )
        except ValueError as error:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail=str(error),
            ) from error
        reports.put(report)
        return ReportView(**asdict(reports.get(project_id, report_id)))

    @application.get(
        "/projects/{project_id}/reports",
        response_model=List[ReportView],
    )
    def list_reports(project_id: str = Depends(authorize_project)):
        return [ReportView(**asdict(report)) for report in reports.list_for_project(project_id)]

    @application.get("/projects/{project_id}/reports/{report_id}/export")
    def export_report(
        report_id: str,
        limit: int = Query(default=100, ge=1, le=1000),
        project_id: str = Depends(authorize_project),
    ):
        try:
            report = reports.get(project_id, report_id)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        payload = render_report(
            report,
            states.list_runs(project_id, limit, job_id=report.job_id),
        )
        extension = report.output_format.lower()
        media_type = "text/csv" if report.output_format == "CSV" else "application/json"
        return Response(
            content=payload,
            media_type=media_type,
            headers={
                "Content-Disposition": 'attachment; filename="{}.{}"'.format(
                    report.report_id, extension
                )
            },
        )

    @application.get(
        "/projects/{project_id}/metering/workloads",
        response_model=WorkloadUsageView,
    )
    def workload_usage(
        period: str = Query(min_length=7, max_length=7),
        output_format: Literal["JSON", "CSV"] = Query(default="JSON", alias="format"),
        project_id: str = Depends(authorize_project),
    ):
        try:
            datetime.strptime(period, "%Y-%m")
        except ValueError as error:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="period must use YYYY-MM",
            ) from error
        usage = workload_meter.usage(project_id, period)
        document = {
            "meter": METER_NAME,
            "project_id": usage.project_id,
            "period": usage.period,
            "workloads": usage.workloads,
            "allowance": usage.allowance,
        }
        if output_format == "JSON":
            return WorkloadUsageView(**document)
        output = "meter,project_id,period,workloads,allowance\r\n{},{},{},{},{}\r\n".format(
            METER_NAME,
            usage.project_id,
            usage.period,
            usage.workloads,
            "" if usage.allowance is None else usage.allowance,
        )
        return Response(
            content=output,
            media_type="text/csv",
            headers={
                "Content-Disposition": 'attachment; filename="workloads-{}.csv"'.format(period)
            },
        )

    @application.get(
        "/projects/{project_id}/run-requests",
        response_model=List[RunRequestStatusView],
    )
    def list_run_requests(
        limit: int = Query(default=100, ge=1, le=1000),
        project_id: str = Depends(authorize_project),
    ):
        return [
            RunRequestStatusView(**asdict(record))
            for record in run_requests.list_for_project(project_id, limit)
        ]

    @application.delete(
        "/projects/{project_id}/run-requests/{request_id}",
        status_code=status.HTTP_204_NO_CONTENT,
    )
    def cancel_run_request(
        request_id: str,
        project_id: str = Depends(authorize_project),
    ) -> None:
        try:
            run_requests.cancel(project_id, request_id)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get(
        "/projects/{project_id}/jobs/{job_id}/runs",
        response_model=List[RunView],
    )
    def list_job_runs(
        job_id: str,
        limit: int = Query(default=100, ge=1, le=1000),
        project_id: str = Depends(authorize_project),
    ):
        return [
            RunView(**asdict(record))
            for record in states.list_runs(project_id, limit, job_id=job_id)
        ]

    @application.post(
        "/projects/{project_id}/jobs/{job_id}/runs",
        response_model=RunRequestView,
        status_code=status.HTTP_202_ACCEPTED,
    )
    def request_job_run(
        request: Request,
        job_id: str,
        payload: Optional[RunParametersInput] = None,
        operator_id: Optional[str] = Header(default=None, alias="X-Artio-Orchestra-Operator-ID"),
        project_id: str = Depends(authorize_project),
    ):
        operator_id = request.state.principal.subject
        try:
            job = registry.get_job(project_id, job_id)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        try:
            scheduled = schedules.get(project_id, job_id)
        except KeyError as error:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    "job has no execution configuration; create its schedule "
                    "with routing and any supported trigger before requesting a run"
                ),
            ) from error
        watch_path = scheduled.local_trigger_details.get("watch_path")
        if watch_path:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail=(
                    "job {} runs when a file arrives in {}, and cannot be run without one; "
                    "put the file there to run it".format(job_id, watch_path)
                ),
            )
        if not job.enabled:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail="job is disabled")
        value = RunRequest(
            request.state.request_id,
            project_id,
            job_id,
            operator_id,
            datetime.now(timezone.utc),
            dict(payload.parameters) if payload is not None else {},
        )
        try:
            return RunRequestView(**asdict(run_requests.enqueue(value)))
        except ValueError as error:
            raise HTTPException(status_code=status.HTTP_409_CONFLICT, detail=str(error)) from error

    @application.get(
        "/projects/{project_id}/runs/{run_id}",
        response_model=RunView,
    )
    def get_run(run_id: str, project_id: str = Depends(authorize_project)):
        try:
            return RunView(**asdict(states.get_run(project_id, run_id)))
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error

    @application.post(
        "/projects/{project_id}/runs/{run_id}/evidence",
        response_model=RunEvidenceSubmissionView,
        status_code=status.HTTP_202_ACCEPTED,
    )
    def submit_run_evidence(
        request: Request,
        run_id: str,
        payload: RunEvidenceInput,
        project_id: str = Depends(authorize_project),
    ):
        """Deliver a committed-pending run's evidence bundle, rebuilt after
        the run (``artio-run evidence retry``) and signed by the Agent that
        ran it.

        The bundle must be this run's: its evidence events carry the run's
        dispatch id and, when the run reported one, artio-run's run id. It is
        queued as the run's final outcome; the outcome consumer verifies the
        signature against the Agent's key, imports it, and moves the run to
        SUCCESS — or quarantines it, saying why, as it does any evidence that
        fails verification.
        """
        try:
            run = states.get_run(project_id, run_id)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        if run.status is not OutcomeStatus.COMMITTED_PENDING:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="run {} is {}; only a committed-pending run takes a delivered bundle".format(
                    run_id, run.status.value
                ),
            )
        recorded = run.evidence or {}
        agent_id = recorded.get("agent_id")
        if not agent_id:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="run {} does not record which Agent ran it, so a bundle cannot be verified".format(run_id),
            )
        try:
            run_evidence.check_bundle_for_run(payload.bundle, project_id, run.correlation_id, recorded)
        except run_evidence.BundleDoesNotBelongToRun as error:
            raise HTTPException(status_code=status.HTTP_422_UNPROCESSABLE_CONTENT, detail=str(error)) from error
        attestation = payload.attestation
        if not all(isinstance(attestation.get(name), str) and attestation[name] for name in ("algorithm", "key_id", "signature")):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
                detail="the attestation requires algorithm, key_id and signature",
            )
        attempt = next(
            (item for item in run.attempts if item.attempt_id == recorded.get("attempt_id")),
            run.attempts[-1] if run.attempts else None,
        )
        tenant_id = projects.tenant_of(project_id)
        if tenant_id is None:
            try:
                tenant_id = schedules.get(project_id, run.job_id).tenant_id
            except KeyError as error:
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT, detail="project {} has no tenant".format(project_id),
                ) from error
        canonical = canonical_bundle(payload.bundle)
        if len(attributes_json(payload.bundle)) > run_evidence.MAXIMUM_INLINE_BUNDLE_BYTES:
            raise HTTPException(
                status_code=status.HTTP_413_CONTENT_TOO_LARGE,
                detail="the bundle is larger than {} bytes".format(run_evidence.MAXIMUM_INLINE_BUNDLE_BYTES),
            )
        digest = hashlib.sha256(canonical).hexdigest()
        identity = "artio-orchestra-evidence:{}:{}:{}".format(project_id, run_id, digest)
        now = datetime.now(timezone.utc)
        now = now.replace(microsecond=(now.microsecond // 1000) * 1000)
        outcome = Outcome(
            envelope=Envelope(
                message_id=str(uuid5(NAMESPACE_URL, identity)),
                correlation_id=run.correlation_id,
                message_type=MessageType.OUTCOME_FINAL,
                timestamp=now,
                source=agent_id,
                target="master.outcome-consumer",
                project_id=project_id,
                tenant_id=tenant_id,
                extra_attributes=attributes_json({
                    run_evidence.EVIDENCE_KEY: {
                        "schema_version": "1.0.0",
                        "attestation": attestation,
                        "bundle": payload.bundle,
                    }
                }),
            ),
            job_id=run.job_id,
            run_id=run.run_id,
            schedule_instance_id=run.run_id,
            attempt_id=attempt.attempt_id if attempt else "",
            attempt_number=attempt.attempt_number if attempt else 0,
            parent_attempt_id=attempt.parent_attempt_id if attempt else None,
            status=OutcomeStatus.SUCCESS,
            started_at=run.started_at,
            ended_at=run.ended_at,
            duration_ms=run.duration_ms,
            exit_code=run.exit_code,
            error=run.error,
            metrics=dict(run.metrics),
            outputs=dict(run.outputs),
            artifact_refs=list(run.artifact_refs),
            produced_datasets=list(run.produced_datasets),
            downstream_signals=list(run.downstream_signals),
        )
        dispatch_id = str(uuid5(NAMESPACE_URL, identity + ":dispatch"))
        try:
            dispatch_outbox.enqueue(DispatchRecord(
                dispatch_id=dispatch_id,
                project_id=project_id,
                topic=TopicNames.outcomes(tenant_id),
                key=project_id,
                value=codec.encode(outcome),
                created_at=now,
            ))
        except DuplicateDispatchError:
            pass  # the same bundle, submitted again: already queued
        return RunEvidenceSubmissionView(
            project_id=project_id,
            run_id=run.run_id,
            correlation_id=run.correlation_id,
            native_run_id=payload.bundle.get("native_run_id"),
            dispatch_id=dispatch_id,
        )

    @application.post(
        "/projects/{project_id}/runs/{run_id}/cancel",
        response_model=CancellationView,
        status_code=status.HTTP_202_ACCEPTED,
    )
    def cancel_run(
        request: Request,
        run_id: str,
        payload: CancellationInput,
        operator_id: Optional[str] = Header(default=None, alias="X-Artio-Orchestra-Operator-ID"),
        project_id: str = Depends(authorize_project),
    ):
        operator_id = request.state.principal.subject
        try:
            run = states.get_run(project_id, run_id)
            queued_dispatch = dispatch_outbox.get(run.correlation_id)
        except KeyError as error:
            raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=str(error)) from error
        if run.status is not OutcomeStatus.RUNNING:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="only a running execution can be cancelled",
            )
        work = codec.decode_dispatch(queued_dispatch.value)
        if work.envelope.project_id != project_id or work.job_id != run.job_id:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="persisted dispatch does not match run ownership",
            )
        command_id = str(uuid5(
            NAMESPACE_URL,
            "artio-orchestra-cancel:{}:{}".format(run.correlation_id, request.state.request_id),
        ))
        try:
            existing = codec.decode_cancellation(dispatch_outbox.get(command_id).value)
            return CancellationView(**asdict(existing))
        except KeyError:
            pass
        requested_at = datetime.now(timezone.utc)
        command = CancelExecution(
            command_id=command_id,
            target_message_id=run.correlation_id,
            tenant_id=work.envelope.tenant_id,
            project_id=project_id,
            target_agent_id=work.envelope.target,
            job_id=run.job_id,
            run_id=run.run_id,
            requested_by=operator_id,
            requested_at=requested_at,
            reason=payload.reason,
        )
        queued = dispatch_outbox.enqueue(DispatchRecord(
            dispatch_id=command.command_id,
            project_id=project_id,
            topic=TopicNames.control(command.tenant_id, project_id),
            key=project_id,
            value=codec.encode(command),
            created_at=requested_at,
        ))
        return CancellationView(**asdict(codec.decode_cancellation(queued.value)))

    _mount_console(application)
    return application


def _mount_console(application: FastAPI) -> None:
    """Serve the built operator console from the API process.

    Enabled by pointing ``ARTIO_ORCHESTRA_CONSOLE_DIST`` at the built ``ui/dist``
    directory (the production image ships it). The console reads its runtime
    configuration — bus label, auth expectations, the project it opens — from ``/ui-config.js``
    so one image serves every transport/auth topology without rebuilds.
    """
    dist = os.environ.get("ARTIO_ORCHESTRA_CONSOLE_DIST", "").strip()
    if not dist:
        return
    root = Path(dist)
    index_file = root / "index.html"
    if not index_file.is_file():
        raise RuntimeError(
            "ARTIO_ORCHESTRA_CONSOLE_DIST points at {}: expected a built ui/dist with index.html".format(dist)
        )
    from fastapi.staticfiles import StaticFiles

    def ui_config() -> Response:
        auth_mode = os.environ.get("ARTIO_ORCHESTRA_AUTH_MODE", "header").strip().lower()
        transport = os.environ.get("ARTIO_ORCHESTRA_TRANSPORT", "kafka").strip().lower()
        bus_label = os.environ.get("ARTIO_ORCHESTRA_BUS_LABEL", "").strip() or (
            "PostgreSQL" if transport == "postgres" else "Kafka"
        )
        config = {
            "apiBase": "/api",
            "busLabel": bus_label,
            "authMode": auth_mode,
        }
        project = os.environ.get("ARTIO_ORCHESTRA_CONSOLE_PROJECT", "").strip()
        if project:
            config["project"] = project
        body = "window.__ARTIO_ORCHESTRA_CONFIG__ = {};".format(json.dumps(config))
        return Response(
            content=body,
            media_type="application/javascript",
            headers={"Cache-Control": "no-store"},
        )

    application.get("/ui-config.js", include_in_schema=False)(ui_config)
    application.mount("/", StaticFiles(directory=str(root), html=True), name="console")


def _identity_issuer_documents(environment):
    """Discovery and JWKS documents, or None when the issuer is not published here."""
    issuer_url = environment.get("ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL", "").strip()
    public_keys = environment.get("ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE", "").strip()
    if not public_keys:
        return None
    if not issuer_url:
        raise ValueError(
            "ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE needs ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL"
        )
    return (
        discovery_document(issuer_url),
        jwks_document(load_public_keys(Path(public_keys))),
    )


def __getattr__(name: str):
    # The ASGI application is built on first use rather than at import:
    # building it opens the Master's PostgreSQL database, and importing this
    # module (tests, tooling) must not need one. ``uvicorn
    # artio_orchestra_master.api:app`` reads the attribute at startup, which
    # is where a missing DSN should fail.
    if name == "app":
        application = create_api()
        globals()["app"] = application
        return application
    raise AttributeError("module {!r} has no attribute {!r}".format(__name__, name))
