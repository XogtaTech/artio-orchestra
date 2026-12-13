from dataclasses import dataclass, field
from datetime import datetime
import hashlib
from typing import Tuple


@dataclass(frozen=True)
class IdentityRequest:
    identity_ref: str
    target_environment_id: str
    project_id: str
    agent_id: str
    ttl_seconds: int = 900
    # The run the identity is for. Reference and Vault leases ignore them;
    # the identity exchange signs them into the run's token.
    job_id: str = ""
    run_id: str = ""
    attempt_id: str = ""

    def __post_init__(self) -> None:
        for name in ("identity_ref", "target_environment_id", "project_id", "agent_id"):
            value = getattr(self, name)
            if not value.strip():
                raise ValueError("{} is required".format(name))
        if not 60 <= self.ttl_seconds <= 3600:
            raise ValueError("identity lease ttl_seconds must be between 60 and 3600")


@dataclass(frozen=True)
class IdentityLease:
    lease_id: str
    provider: str
    credential_handle: str = field(repr=False)
    target_environment_id: str
    project_id: str
    agent_id: str
    issued_at: datetime
    expires_at: datetime
    scopes: Tuple[str, ...]

    def __post_init__(self) -> None:
        if self.issued_at.tzinfo is None or self.expires_at.tzinfo is None:
            raise ValueError("identity lease timestamps must be timezone-aware")
        if self.expires_at <= self.issued_at:
            raise ValueError("identity lease must expire after it is issued")

    def is_expired(self, at: datetime) -> bool:
        if at.tzinfo is None:
            raise ValueError("expiration check must be timezone-aware")
        return at >= self.expires_at

    @property
    def audit_handle(self) -> str:
        """Stable, non-secret identifier suitable for audit records."""
        digest = hashlib.sha256(self.credential_handle.encode("utf-8")).hexdigest()
        return "{}:{}".format(self.provider, digest[:24])

    def remaining_seconds(self, at: datetime) -> int:
        if at.tzinfo is None:
            raise ValueError("remaining lease check must be timezone-aware")
        return max(0, int((self.expires_at - at).total_seconds()))
