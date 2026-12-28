"""A run's evidence as the console and API show it, and the rules a bundle
delivered after the run must pass.

A run that committed its data and could not write its evidence bundle (artio-run
exit 3) is COMMITTED_PENDING: its rows must not be sent again, and its evidence
is still to come. The bundle is rebuilt later (``artio-run evidence retry``),
signed by the Agent that ran the job, and submitted to
``POST /projects/{project_id}/runs/{run_id}/evidence``. The API checks that the
bundle belongs to the run and queues it as the run's final outcome; the outcome
consumer verifies its signature exactly as it verifies any evidence, imports
it, and moves the run to SUCCESS.

What is kept per run (``scheduler_runs.evidence_json``) is a summary, never the
bundle: which Agent reported the run (the key its evidence must be signed
with), artio-run's run id and run state, whether Orchestra holds the bundle,
and the bundle's own ``delivery`` and ``dq`` sections.
"""

import json
from dataclasses import replace
from typing import Any, Dict, List, Mapping, Optional
from uuid import NAMESPACE_URL, uuid5

from artio_orchestra_core import Outcome, OutcomeStatus
from artio_orchestra_core.outcome_attributes import EVIDENCE_KEY as EVIDENCE_KEY
from artio_orchestra_core.outcome_attributes import RUN_STATE_KEY as RUN_STATE_KEY

#: What makes a dispatch, or the job it is made from, governed.
GOVERNANCE_KEY = "artio_orchestra_governance"

#: Orchestra's evidence states for a run.
EVIDENCE_DELIVERED = "DELIVERED"
EVIDENCE_PENDING = "PENDING"
EVIDENCE_NOT_REQUESTED = "NOT_REQUESTED"
#: It arrived and the Master refused it; ``run_state.evidence_error`` says why.
EVIDENCE_REJECTED = "REJECTED"
#: The run failed and left none.
EVIDENCE_MISSING = "MISSING"

#: Whether Orchestra kept the bundle's signature (governance_signed_bundles).
#: A run recorded before it did has no field, which reads as not recorded.
SIGNATURE_RECORDED = "RECORDED"
SIGNATURE_NOT_RECORDED = "NOT_RECORDED"

#: The DQ verdicts artio-run reaches. not_applicable is a check with nothing
#: to compare (a first run); indeterminate is a comparison that could not be
#: made. Neither is a pass.
DQ_VERDICTS = ("pass", "warn", "fail", "not_applicable", "indeterminate")

#: The largest bundle taken inline after the run: the Agent's own inline limit,
#: since it travels the outcome topic the same way.
MAXIMUM_INLINE_BUNDLE_BYTES = 512 * 1024

_MAXIMUM_TEXT = 4096
_MAXIMUM_DQ = 200
_RUN_STATE_TEXT = (
    "native_run_id", "contract", "run_dir", "state_path", "data", "checkpoint",
    "checkpoint_error", "evidence", "evidence_error", "archive_error", "guidance",
    "updated_at", "state_unavailable",
)


class BundleDoesNotBelongToRun(ValueError):
    """A bundle submitted for a run that is not that run's."""


def attributes(outcome: Outcome) -> Mapping[str, Any]:
    return _object(outcome.envelope.extra_attributes)


def _object(payload: bytes) -> Dict[str, Any]:
    if not payload:
        return {}
    try:
        document = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return document if isinstance(document, dict) else {}


def run_state(outcome: Outcome) -> Optional[Dict[str, Any]]:
    """The run state the Agent reported with an outcome, cleaned to what is
    shown; None when it reported none."""
    state = attributes(outcome).get(RUN_STATE_KEY)
    if not isinstance(state, dict):
        return None
    out: Dict[str, Any] = {}
    for name in _RUN_STATE_TEXT:
        value = state.get(name)
        if isinstance(value, str) and value:
            out[name] = value[:_MAXIMUM_TEXT]
    if isinstance(state.get("rows_must_not_be_resent"), bool):
        out["rows_must_not_be_resent"] = state["rows_must_not_be_resent"]
    for name in ("bundle_received", "repeatable"):
        if isinstance(state.get(name), bool):
            out[name] = state[name]
    pending = state.get("pending")
    out["pending"] = [
        item for item in pending if isinstance(item, str) and item in ("checkpoint", "evidence", "archive")
    ] if isinstance(pending, list) else []
    return out


def may_have_committed(outcome: Outcome) -> bool:
    """A failed run whose Agent could not show that it left no rows behind.
    Nothing runs it, or anything that compensates for it, by itself.

    A governed run whose Agent does not say counts as one: an Agent before
    v1.7.0 leaves the field out of failures it cannot answer for. One of a job
    that is declared repeatable does not: it does no harm twice."""
    if outcome.status is not OutcomeStatus.FAILED:
        return False
    state = run_state(outcome) or {}
    if state.get("repeatable") is True:
        return False
    governed = EVIDENCE_KEY in attributes(outcome) or "bundle_received" in state
    return state.get("rows_must_not_be_resent", governed) is True


def is_governed(job_attributes: bytes) -> bool:
    """Whether a job asks for governance, by its own extra attributes."""
    return GOVERNANCE_KEY in _object(job_attributes)


def is_repeatable(job_attributes: bytes) -> bool:
    """Whether a job declares that running it a second time does no harm
    (``artio_orchestra_governance.repeatable``). It does unless it says so."""
    specification = _object(job_attributes).get(GOVERNANCE_KEY)
    return isinstance(specification, dict) and specification.get("repeatable") is True


def check_job(job_attributes: bytes) -> None:
    """Refuse a job whose declaration could be taken for the opposite."""
    specification = _object(job_attributes).get(GOVERNANCE_KEY)
    if isinstance(specification, dict) and not isinstance(specification.get("repeatable", False), bool):
        raise ValueError("artio_orchestra_governance.repeatable must be true or false")


def judged(outcome: Outcome, bundle: Optional[Mapping[str, Any]] = None, job_attributes: bytes = b"") -> Outcome:
    """The outcome with what it leaves unsaid about a failed run's rows filled
    in, so that everything that acts on it or shows it agrees: they must not
    be resent when its bundle says so, or when the run was governed and its
    Agent did not say. The job as it is now is asked only for what the Agent,
    which had the job as it was, leaves out."""
    if outcome.status is not OutcomeStatus.FAILED:
        return outcome
    if "repeatable" not in (run_state(outcome) or {}) and is_repeatable(job_attributes):
        return _with_run_state(outcome, repeatable=True)
    governed = is_governed(job_attributes)
    said = (run_state(outcome) or {}).get("rows_must_not_be_resent")
    delivery = bundle_sections(bundle)["delivery"] if bundle is not None else None
    if said is True or not (
        may_have_committed(outcome)
        or (governed and said is None)
        or (delivery or {}).get("rows_must_not_be_resent") is True
    ):
        return outcome
    return _with_run_state(outcome, rows_must_not_be_resent=True)


def _with_run_state(outcome: Outcome, **said: bool) -> Outcome:
    document = dict(attributes(outcome))
    document[RUN_STATE_KEY] = {**(run_state(outcome) or {}), **said}
    return replace(outcome, envelope=replace(
        outcome.envelope, extra_attributes=json.dumps(document, sort_keys=True).encode("utf-8")))


def rejected(outcome: Outcome, reason: str) -> Outcome:
    """What is recorded when an outcome's evidence is refused: the run ended,
    and its evidence did not hold.

    A success is not one without its evidence, so it is committed-pending, as
    it is when the evidence never arrives. A failure is still a failure. The
    message id is another than the refused outcome's, which is delivered under
    its own when it is replayed.
    """
    state = dict(run_state(outcome) or {})
    succeeded = outcome.status in (OutcomeStatus.SUCCESS, OutcomeStatus.COMMITTED_PENDING)
    state.update({"evidence": "rejected", "evidence_error": reason[:_MAXIMUM_TEXT], "bundle_received": True})
    if succeeded or may_have_committed(outcome):
        state.setdefault("rows_must_not_be_resent", True)
    if succeeded:
        state["pending"] = [item for item in state.get("pending", []) if item != "evidence"] + ["evidence"]
    return replace(
        outcome,
        status=OutcomeStatus.COMMITTED_PENDING if succeeded else outcome.status,
        envelope=replace(
            outcome.envelope,
            message_id=str(uuid5(NAMESPACE_URL, "artio-orchestra-evidence-rejected:{}:{}".format(
                outcome.envelope.message_id, reason))),
            extra_attributes=json.dumps({RUN_STATE_KEY: state}, sort_keys=True).encode("utf-8"),
        ),
    )


def summary(outcome: Outcome, bundle: Optional[Mapping[str, Any]]) -> Optional[Dict[str, Any]]:
    """What is recorded about a final outcome's evidence; None for an outcome
    that has nothing to say about it (an ungoverned job that did not report a
    run state)."""
    if outcome.status is OutcomeStatus.RUNNING:
        return None
    state = run_state(outcome)
    if bundle is None and state is None:
        return None
    governed = bundle is not None or (state is not None and "bundle_received" in state)
    record: Dict[str, Any] = {
        "evidence": (
            EVIDENCE_DELIVERED if bundle is not None
            else EVIDENCE_REJECTED if state is not None and state.get("evidence") == "rejected"
            else EVIDENCE_MISSING if governed and outcome.status is OutcomeStatus.FAILED
            else EVIDENCE_PENDING if governed
            else EVIDENCE_NOT_REQUESTED
        ),
        "signature": SIGNATURE_RECORDED if bundle is not None else SIGNATURE_NOT_RECORDED,
        "agent_id": outcome.envelope.source,
        "attempt_id": outcome.attempt_id,
        "native_run_id": None,
        "pending": [],
        "run_state": None,
        "delivery": None,
        "dq": [],
    }
    if state is not None:
        record["run_state"] = state
        record["native_run_id"] = state.get("native_run_id")
        record["pending"] = list(state.get("pending", []))
        if record["evidence"] == EVIDENCE_PENDING and "evidence" not in record["pending"]:
            record["pending"].append("evidence")
    if bundle is not None:
        record.update(bundle_sections(bundle))
        record["native_run_id"] = bundle.get("native_run_id") or record["native_run_id"]
        record["pending"] = [item for item in record["pending"] if item != "evidence"]
    return record


def resolved(previous: Optional[Mapping[str, Any]], outcome: Outcome, bundle: Mapping[str, Any]) -> Dict[str, Any]:
    """The summary of a committed-pending run once its bundle is accepted."""
    record = dict(previous or {})
    record.update(bundle_sections(bundle))
    record["evidence"] = EVIDENCE_DELIVERED
    record["signature"] = SIGNATURE_RECORDED
    record["native_run_id"] = bundle.get("native_run_id") or record.get("native_run_id")
    record["pending"] = [item for item in record.get("pending", []) if item != "evidence"]
    record["resolved_at"] = (outcome.envelope.timestamp).isoformat()
    record.setdefault("agent_id", outcome.envelope.source)
    return record


def bundle_sections(bundle: Mapping[str, Any]) -> Dict[str, Any]:
    """The bundle's ``delivery`` and ``dq`` sections, as far as they are
    well formed. Both are additive within schema 1.x; a bundle without them
    shows none."""
    out: Dict[str, Any] = {"delivery": None, "dq": []}
    delivery = bundle.get("delivery")
    if isinstance(delivery, dict):
        cleaned: Dict[str, Any] = {}
        for name in ("data", "checkpoint"):
            if isinstance(delivery.get(name), str):
                cleaned[name] = delivery[name][:_MAXIMUM_TEXT]
        if isinstance(delivery.get("rows_must_not_be_resent"), bool):
            cleaned["rows_must_not_be_resent"] = delivery["rows_must_not_be_resent"]
        out["delivery"] = cleaned or None
    dq = bundle.get("dq")
    if isinstance(dq, list):
        results: List[Dict[str, str]] = []
        for item in dq[:_MAXIMUM_DQ]:
            if not isinstance(item, dict):
                continue
            check, verdict = item.get("check"), item.get("verdict")
            if not isinstance(check, str) or not check or not isinstance(verdict, str) or not verdict:
                continue
            result = {"check": check[:_MAXIMUM_TEXT], "verdict": verdict[:64]}
            for name in ("detail", "reason", "on_fail"):
                if isinstance(item.get(name), str) and item[name]:
                    result[name] = item[name][:_MAXIMUM_TEXT]
            results.append(result)
        out["dq"] = results
    return out


def check_bundle_for_run(
    bundle: Mapping[str, Any],
    project_id: str,
    correlation_id: str,
    recorded: Optional[Mapping[str, Any]],
) -> None:
    """Refuse a bundle that is not this run's.

    A run is bound to its bundle by Orchestra's dispatch id, which the Agent
    hands artio-run as the context's correlation_id and artio-run writes on
    every evidence event; and, when the run reported it, by artio-run's own
    run id. A bundle with no evidence event names no run at all, and is
    refused for that reason rather than accepted vacuously.
    """
    if not isinstance(bundle, dict):
        raise BundleDoesNotBelongToRun("the evidence bundle must be a JSON object")
    if bundle.get("project_id") != project_id:
        raise BundleDoesNotBelongToRun(
            "the bundle is for project {!r}, not {!r}".format(bundle.get("project_id"), project_id)
        )
    events = bundle.get("evidence_events")
    if not isinstance(events, list) or not events:
        raise BundleDoesNotBelongToRun("the bundle has no evidence event, so it names no run")
    for event in events:
        if not isinstance(event, dict) or event.get("correlation_id") != correlation_id:
            raise BundleDoesNotBelongToRun(
                "the bundle's evidence is for dispatch {!r}, not this run's {!r}".format(
                    event.get("correlation_id") if isinstance(event, dict) else None,
                    correlation_id,
                )
            )
    native = (recorded or {}).get("native_run_id")
    if native and bundle.get("native_run_id") != native:
        raise BundleDoesNotBelongToRun(
            "the bundle is for artio-run run {!r}; this run committed as {!r}".format(
                bundle.get("native_run_id"), native
            )
        )
