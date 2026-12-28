from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from artio_orchestra_core import RuntimeType


@dataclass(frozen=True)
class ExecutionRecord:
    message_id: str
    run_id: str
    runtime_type: RuntimeType
    started_at: datetime
    status: str
    schedule_instance_id: str
    attempt_id: str
    attempt_number: int
    parent_attempt_id: Optional[str] = None
    remote_handle: Optional[str] = None
    completed_at: Optional[datetime] = None
    selected_pool: Optional[str] = None
    resume_pool: Optional[str] = None
    checkpoint_ref: Optional[str] = None
    preemption_count: int = 0
    preemption_reason: Optional[str] = None
    #: How it ended, encoded, while that is not known to be published.
    final_outcome: Optional[bytes] = None
