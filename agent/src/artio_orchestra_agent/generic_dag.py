from dataclasses import dataclass
from datetime import datetime
from types import MappingProxyType
from typing import Mapping, Optional, Tuple

from artio_orchestra_core import (
    DependencyLogic,
    ExecutionMode,
    JobAction,
    JobDependency,
    MisfirePolicy,
    RuntimeResources,
    RuntimeType,
    TriggerContext,
    WorkDispatch,
)


@dataclass(frozen=True)
class ExecutionPlan:
    message_id: str
    correlation_id: str
    tenant_id: str
    project_id: str
    job_id: str
    job_type: str
    runtime_type: RuntimeType
    execution_mode: ExecutionMode
    target_environment_ref: str
    runtime_identity_ref: str
    image: Optional[str]
    entrypoint: Optional[str]
    command: Tuple[str, ...]
    args: Tuple[str, ...]
    environment: Mapping[str, str]
    resources: RuntimeResources
    artifact_ref: Optional[str]
    target_ref: Mapping[str, str]
    priority: int
    retries: int
    timeout_seconds: Optional[int]
    dependencies: Tuple[JobDependency, ...]
    dependency_logic: DependencyLogic
    trigger_context: TriggerContext
    actions: Tuple[JobAction, ...]
    group_id: Optional[str]
    earliest_start: Optional[datetime]
    latest_start: Optional[datetime]
    must_complete_by: Optional[datetime]
    misfire_policy: MisfirePolicy
    extra_attributes: bytes
    schedule_instance_id: str = ""
    attempt_id: str = ""
    attempt_number: int = 0
    parent_attempt_id: Optional[str] = None
    # Directories and files the Agent made for this run alone (its token,
    # credential and governance directories): the only entries under the
    # Agent's private roots an isolated LOCAL_POD job can see. Set by the
    # Agent, never from the dispatch.
    private_paths: Tuple[str, ...] = ()


class GenericDagInterpreter:
    """The single standard-schema interpreter used for every Artio Orchestra job."""

    def interpret(self, work: WorkDispatch) -> ExecutionPlan:
        launch = work.launch_spec
        if not launch.runtime_identity_ref:
            raise ValueError("dispatch must resolve runtime_identity_ref before execution")
        return ExecutionPlan(
            message_id=work.envelope.message_id,
            correlation_id=work.envelope.correlation_id,
            schedule_instance_id=work.schedule_instance_id,
            attempt_id=work.attempt_id,
            attempt_number=work.attempt_number,
            parent_attempt_id=work.parent_attempt_id,
            tenant_id=work.envelope.tenant_id,
            project_id=work.envelope.project_id,
            job_id=work.job_id,
            job_type=work.job_type,
            runtime_type=launch.runtime_type,
            execution_mode=launch.execution_mode,
            target_environment_ref=launch.target_environment_ref,
            runtime_identity_ref=launch.runtime_identity_ref,
            image=launch.image,
            entrypoint=launch.entrypoint,
            command=tuple(launch.command),
            args=tuple(launch.args),
            environment=MappingProxyType(dict(launch.env)),
            resources=launch.resources,
            artifact_ref=launch.artifact_ref,
            target_ref=MappingProxyType(dict(launch.target_ref)),
            priority=work.priority,
            retries=work.retries,
            timeout_seconds=work.timeout_seconds,
            dependencies=tuple(work.dependencies),
            dependency_logic=work.dependency_logic,
            trigger_context=work.trigger_context,
            actions=tuple(work.actions),
            group_id=work.group_id,
            earliest_start=work.earliest_start,
            latest_start=work.latest_start,
            must_complete_by=work.must_complete_by,
            misfire_policy=work.misfire_policy,
            extra_attributes=work.envelope.extra_attributes,
        )
