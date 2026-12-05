from dataclasses import dataclass, field
from enum import Enum
from typing import Mapping, Optional, Tuple

from artio_orchestra_core import LaunchSpec
from artio_orchestra_master.recovery_policy import RecoveryPolicy


class EnvironmentKind(str, Enum):
    K8S_CLUSTER = "K8S_CLUSTER"
    CLOUD_PROJECT = "CLOUD_PROJECT"


@dataclass(frozen=True)
class TargetEnvironment:
    environment_id: str
    name: str
    kind: EnvironmentKind
    project_id: str
    region: str
    runtime_identity_ref: str
    serving_agents: Tuple[str, ...]
    endpoints: Mapping[str, str] = field(default_factory=dict)
    version: int = 1

    def __post_init__(self) -> None:
        for name in (
            "environment_id",
            "name",
            "project_id",
            "region",
            "runtime_identity_ref",
        ):
            if not getattr(self, name).strip():
                raise ValueError("{} is required".format(name))
        if not self.serving_agents or any(not agent.strip() for agent in self.serving_agents):
            raise ValueError("at least one serving agent is required")
        if self.version < 1:
            raise ValueError("version must be at least one")


@dataclass(frozen=True)
class JobDefinition:
    job_id: str
    name: str
    project_id: str
    job_type: str
    launch_spec: LaunchSpec
    dependencies: Tuple[str, ...] = ()
    priority: int = 0
    timeout_seconds: Optional[int] = None
    retries: int = 0
    recovery_policy: RecoveryPolicy = field(default_factory=RecoveryPolicy)
    extra_attributes: bytes = b""
    enabled: bool = True
    version: int = 1

    def __post_init__(self) -> None:
        for name in ("job_id", "name", "project_id", "job_type"):
            if not getattr(self, name).strip():
                raise ValueError("{} is required".format(name))
        if self.job_id in self.dependencies:
            raise ValueError("job cannot depend on itself")
        if len(set(self.dependencies)) != len(self.dependencies):
            raise ValueError("job dependencies must be unique")
        if self.retries < 0:
            raise ValueError("retries cannot be negative")
        if self.timeout_seconds is not None and self.timeout_seconds < 1:
            raise ValueError("timeout_seconds must be positive")
        if not isinstance(self.extra_attributes, bytes):
            raise TypeError("extra_attributes must remain opaque bytes")
        if self.version < 1:
            raise ValueError("version must be at least one")
