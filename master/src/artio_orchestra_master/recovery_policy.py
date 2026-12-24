"""Declarative failure recovery compiled into Artio Orchestra's idempotent actions."""

import json
from dataclasses import dataclass
from typing import Any, Mapping, Tuple

from artio_orchestra_core import ActionEvent, ActionType, JobAction, Outcome, OutcomeStatus
from artio_orchestra_master import run_evidence


@dataclass(frozen=True)
class RecoveryPolicy:
    restart: bool = False
    partial_rerun: bool = False
    restart_exit_codes: Tuple[int, ...] = ()
    restart_error_contains: Tuple[str, ...] = ()
    compensating_job_id: str = ""
    escalation_channels: Tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.partial_rerun and not self.restart:
            raise ValueError("partial_rerun requires restart")
        if any(not channel.strip() for channel in self.escalation_channels):
            raise ValueError("escalation channels cannot be blank")
        if len(set(self.escalation_channels)) != len(self.escalation_channels):
            raise ValueError("escalation channels must be unique")
        if any(not text.strip() for text in self.restart_error_contains):
            raise ValueError("restart error matchers cannot be blank")

    @staticmethod
    def parse(document: Mapping[str, Any]) -> "RecoveryPolicy":
        allowed = {
            "restart",
            "partialRerun",
            "restartExitCodes",
            "restartErrorContains",
            "compensatingJobId",
            "escalationChannels",
        }
        unknown = set(document) - allowed
        if unknown:
            raise ValueError("unknown recovery policy field(s): {}".format(
                ", ".join(sorted(unknown))
            ))
        return RecoveryPolicy(
            restart=bool(document.get("restart", False)),
            partial_rerun=bool(document.get("partialRerun", False)),
            restart_exit_codes=tuple(int(code) for code in document.get("restartExitCodes", ())),
            restart_error_contains=tuple(
                str(text) for text in document.get("restartErrorContains", ())
            ),
            compensating_job_id=str(document.get("compensatingJobId", "")).strip(),
            escalation_channels=tuple(
                str(channel) for channel in document.get("escalationChannels", ())
            ),
        )

    @staticmethod
    def from_bytes(payload: bytes) -> "RecoveryPolicy":
        if not payload:
            return RecoveryPolicy()
        try:
            document = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, ValueError) as error:
            raise ValueError("recovery policy must be UTF-8 JSON") from error
        if not isinstance(document, dict):
            raise ValueError("recovery policy must be a JSON object")
        return RecoveryPolicy.parse(document)

    def to_dict(self) -> dict:
        return {
            "restart": self.restart,
            "partialRerun": self.partial_rerun,
            "restartExitCodes": list(self.restart_exit_codes),
            "restartErrorContains": list(self.restart_error_contains),
            "compensatingJobId": self.compensating_job_id,
            "escalationChannels": list(self.escalation_channels),
        }

    def to_bytes(self) -> bytes:
        if self == RecoveryPolicy():
            return b""
        return json.dumps(self.to_dict(), sort_keys=True, separators=(",", ":")).encode("utf-8")

    def actions_for(self, outcome: Outcome) -> Tuple[JobAction, ...]:
        if outcome.status is OutcomeStatus.COMMITTED_PENDING or run_evidence.may_have_committed(outcome):
            # The rows committed, or may have: never restarted, never compensated, whatever
            # the exit code or error matchers say. The escalation channels
            # are told, because something is still pending.
            return tuple(
                JobAction(
                    ActionEvent.FAILURE,
                    ActionType.NOTIFY,
                    {"channel": channel, "recovery_policy": "true"},
                )
                for channel in self.escalation_channels
            )
        if outcome.status is not OutcomeStatus.FAILED:
            return ()

        actions = []
        if self.restart and self._restart_matches(outcome):
            actions.append(JobAction(
                ActionEvent.FAILURE,
                ActionType.RERUN,
                {
                    "recovery_policy": "true",
                    "rerun_scope": "partial" if self.partial_rerun else "full",
                },
            ))
        if self.compensating_job_id:
            actions.append(JobAction(
                ActionEvent.FAILURE,
                ActionType.FORCE_DOWNSTREAM,
                {
                    "job_id": self.compensating_job_id,
                    "recovery_policy": "true",
                    "role": "compensation",
                },
            ))
        for channel in self.escalation_channels:
            actions.append(JobAction(
                ActionEvent.FAILURE,
                ActionType.NOTIFY,
                {"channel": channel, "recovery_policy": "true"},
            ))
        return tuple(actions)

    def _restart_matches(self, outcome: Outcome) -> bool:
        if self.restart_exit_codes and outcome.exit_code not in self.restart_exit_codes:
            return False
        if self.restart_error_contains:
            error = (outcome.error or "").lower()
            if not any(fragment.lower() in error for fragment in self.restart_error_contains):
                return False
        return True
