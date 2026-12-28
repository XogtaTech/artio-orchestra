from dataclasses import dataclass
from datetime import datetime
from typing import Optional

from artio_orchestra_core import RuntimeType


#: A local job that was certainly not started (``ExecutionRecord.local_job``).
HELD = "HELD"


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
    #: HELD, its first process as JSON (``JobProcess``), or None: not known.
    local_job: Optional[str] = None
    #: The Agent process that has it in hand; empty when none does.
    owner: str = ""
    #: That process has not renewed its lease in time.
    lease_over: bool = True

    #: The encoded command of whoever cancelled it, for the process that has it.
    cancellation: Optional[bytes] = None

    @property
    def may_have_started(self) -> bool:
        return self.local_job != HELD
