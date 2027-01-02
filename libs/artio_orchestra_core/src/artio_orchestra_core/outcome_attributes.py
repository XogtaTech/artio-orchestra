"""What of an outcome Agent and Master both have to know: the keys of its extra
attributes, and what its texts may hold."""

from dataclasses import replace

from artio_orchestra_core.models import Outcome

#: The signed evidence of a governed run, or where it lies.
EVIDENCE_KEY = "artio_orchestra_governance_evidence"
#: What the run said of itself, and whether its rows may be sent again.
RUN_STATE_KEY = "artio_orchestra_run_state"
#: What of a run state is shown and acted on. The rest is not.
RUN_STATE_TEXTS = (
    "native_run_id", "contract", "run_dir", "state_path", "data", "checkpoint",
    "checkpoint_error", "evidence", "evidence_error", "archive_error", "guidance",
    "updated_at", "state_unavailable",
)
RUN_STATE_FLAGS = ("rows_must_not_be_resent", "bundle_received", "repeatable")


def storable(text: str) -> str:
    """The text with what no message or no PostgreSQL text can hold written
    out: half a character (``\\ud83d``), and NUL (``\\x00``), which a job can
    print like any other."""
    return text.encode("utf-8", "backslashreplace").decode("utf-8").replace("\x00", "\\x00")


def storable_outcome(outcome: Outcome) -> Outcome:
    """The outcome with texts that can be sent and stored. One that could not
    would fail at every attempt, and its run never end."""
    return replace(
        outcome,
        error=storable(outcome.error) if outcome.error else outcome.error,
        outputs={storable(name): storable(value) for name, value in outcome.outputs.items()},
        metrics={storable(name): value for name, value in outcome.metrics.items()},
        artifact_refs=[storable(each) for each in outcome.artifact_refs],
        produced_datasets=[storable(each) for each in outcome.produced_datasets],
        downstream_signals=[storable(each) for each in outcome.downstream_signals],
    )
