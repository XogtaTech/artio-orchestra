"""An outcome that Kafka refuses as too large, made to fit.

How a run ended must arrive: an outcome that no attempt can send leaves its
run open for ever, and with it the job. So it goes out shorter, step by step:
first what is there for reading only, at last everything but how it ended and
what other jobs start with. A run whose parameters or signals cannot be sent
does not stay a success: whatever depends on it would run without them.
"""

import json
import logging
from dataclasses import replace
from typing import Any, Dict, Iterable, Iterator, Optional

from artio_orchestra_core import Outcome, OutcomeStatus
from artio_orchestra_core.outcome_attributes import EVIDENCE_KEY, RUN_STATE_FLAGS, RUN_STATE_KEY, RUN_STATE_TEXTS
from artio_orchestra_identity.own_link import EGRESS_PROXY_ATTRIBUTE

from artio_orchestra_kafka.kafka_bus import MessageTooLarge

LOGGER = logging.getLogger(__name__)

#: What is kept of the end of a job's error, of all its outputs together, and
#: of its lists of artifacts and datasets together. It says last how it ended.
#: And how large the signals may be in the last form.
SHORTENED_BYTES = 32_768
#: What is kept of each text in the last form.
_LAST_TEXT = 1024
#: What says where the evidence lies has about one KiB. It holds texts from the
#: definition of the job, so it can have more, and is left out at the very last.
_POINTER_BYTES = 16_384

#: A job that depends on this one runs with these outputs as its parameters:
#: they go whole or not at all.
_PARAMETER = "param."


def publish_outcome(bus, codec, topic: str, key: str, outcome: Outcome, value: Optional[bytes] = None) -> Outcome:
    """Publish an outcome, and return it as it went out. ``value``: the
    outcome encoded, when that is at hand."""
    try:
        bus.publish(topic, key, value if value is not None else codec.encode(outcome))
        return outcome
    except MessageTooLarge as error:
        refused = error
    for form in shorter(outcome):
        LOGGER.warning(
            "the outcome of dispatch %s for job %s is too large for Kafka: a shorter one is sent",
            outcome.envelope.correlation_id, outcome.job_id)
        try:
            bus.publish(topic, key, codec.encode(form))
            return form
        except MessageTooLarge as error:
            refused = error
    raise refused


def shorter(outcome: Outcome) -> Iterator[Outcome]:
    """The outcome in fewer and fewer bytes. The last has at most some tens of
    KiB, whatever was in it."""
    texts = replace(
        outcome, error=_end(outcome.error, SHORTENED_BYTES) if outcome.error else outcome.error,
        outputs=_outputs(outcome.outputs))
    yield texts
    yield _without_long_lists(texts)
    yield _how_it_ended(outcome)
    if _parameters(outcome):
        yield _how_it_ended(outcome, parameters=False)
    if len(outcome.envelope.extra_attributes) > _POINTER_BYTES:
        yield _how_it_ended(outcome, parameters=False, pointer=False)


def _size(texts: Iterable[str]) -> int:
    # An empty one takes room in a message too.
    return sum(len(text.encode("utf-8", "replace")) + 4 for text in texts)


def _parameters(outcome: Outcome) -> Dict[str, str]:
    return {name: value for name, value in outcome.outputs.items() if name.startswith(_PARAMETER)}


def _end(text: str, limit: int) -> str:
    # In bytes, as Kafka counts: a character can take four.
    encoded = text.encode("utf-8", "replace")
    if len(encoded) <= limit:
        return text
    return "...[artio-orchestra: too large to report in full; the last {} bytes follow]\n{}".format(
        limit, encoded[-limit:].decode("utf-8", "ignore"))


def _outputs(outputs: Dict[str, str]) -> Dict[str, str]:
    """The parameters whole, and all others within one limit, the shortest
    first: what a short one leaves goes to the long ones."""
    left, kept = SHORTENED_BYTES, {name: value for name, value in outputs.items() if name.startswith(_PARAMETER)}
    in_order = sorted((name for name in outputs if name not in kept), key=lambda name: len(outputs[name]))
    for number, name in enumerate(in_order):
        left -= len(name.encode("utf-8", "replace"))
        if left <= 0:
            kept["artio_orchestra_outputs_left_out"] = "{} of {}".format(len(in_order) - number, len(in_order))
            break
        share = left // (len(in_order) - number)
        kept[name] = _end(outputs[name], share)
        left -= min(share, len(outputs[name].encode("utf-8", "replace")))
    return kept


def _without_long_lists(outcome: Outcome) -> Outcome:
    """What of an outcome is for reading only, cut to what fits: the lists of
    artifacts and datasets, and the metrics. Its status, evidence and signals,
    which others act on, stay whole."""
    left, kept = SHORTENED_BYTES, {}
    for name in ("artifact_refs", "produced_datasets"):
        kept[name] = []
        for item in getattr(outcome, name):
            left -= len(item.encode("utf-8", "replace"))
            if left < 0:
                break
            kept[name].append(item)
    dropped = "too large to report in full: {} artifacts, {} datasets and {} metrics are left out".format(
        len(outcome.artifact_refs) - len(kept["artifact_refs"]),
        len(outcome.produced_datasets) - len(kept["produced_datasets"]), len(outcome.metrics))
    return replace(outcome, **kept, metrics={}, outputs={**outcome.outputs, "artio_orchestra_shortened": dropped})


def _how_it_ended(outcome: Outcome, parameters: bool = True, pointer: bool = True) -> Outcome:
    """The status, and what is acted on: whether the rows may be sent again,
    the parameters and the signals. A run that succeeded, and whose evidence,
    parameters or signals cannot be sent, is committed-pending: it is not run
    again, whatever depends on it does not start, and its alerts say so."""
    said = _object(outcome.envelope.extra_attributes)
    evidence, state = said.get(EVIDENCE_KEY), said.get(RUN_STATE_KEY)
    inline = isinstance(evidence, dict) and "bundle" in evidence
    size = len(json.dumps(
        evidence["bundle"] if inline else evidence, ensure_ascii=False).encode("utf-8", "replace"))
    unsent = inline or (isinstance(evidence, dict) and not pointer)
    signals = outcome.downstream_signals if _size(outcome.downstream_signals) <= SHORTENED_BYTES else []
    missing, advice = [], []
    if outcome.downstream_signals and not signals:
        missing.append("{} signals ({}, ...)".format(
            len(outcome.downstream_signals), ", ".join(_start(each) for each in outcome.downstream_signals[:3])))
        advice.append("{} were not sent. Start the jobs that wait for them with Run now.".format(missing[-1]))
    if not parameters and _parameters(outcome):
        names = sorted(_parameters(outcome))
        missing.append("{} parameters ({}{})".format(
            len(names), ", ".join(_start(each) for each in names[:3]), ", ..." if len(names) > 3 else ""))
        advice.append(
            "{} were not sent. Start the jobs that depend on this one with Run now, and give them these.".format(missing[-1]))
    error = _end(outcome.error, 4 * _LAST_TEXT) if outcome.error else outcome.error
    if missing:
        error = "[artio-orchestra: too large for one message of Kafka, and not sent: {}. What depends on them does not run]{}".format(
            " and ".join(missing), "\n" + error if error else "")
    status = outcome.status
    if status is OutcomeStatus.SUCCESS and (unsent or missing):
        status = OutcomeStatus.COMMITTED_PENDING
    kept: Dict[str, Any] = {}
    if isinstance(evidence, dict) and not unsent:
        kept[EVIDENCE_KEY] = evidence  # it says where the bundle is
    if isinstance(evidence, dict) or isinstance(state, dict) or status is not outcome.status:
        state = state if isinstance(state, dict) else {}
        pending = state.get("pending") if isinstance(state.get("pending"), list) else []
        outstanding = [item for item in ("checkpoint", "evidence", "archive") if item in pending]
        state = {
            **{name: state[name] for name in RUN_STATE_FLAGS if isinstance(state.get(name), bool)},
            **{name: _end(state[name], _LAST_TEXT) for name in RUN_STATE_TEXTS if isinstance(state.get(name), str)},
        }
        if status is not outcome.status:
            state["rows_must_not_be_resent"] = True
        if unsent:
            state.setdefault("rows_must_not_be_resent", True)
            state.update({
                "bundle_received": False, "evidence": "failed",
                "evidence_error": "the {} has {} bytes, and was too large for one message of Kafka".format(
                    "evidence bundle" if inline else "account of where the evidence lies", size),
            })
            outstanding = [*outstanding, *(["evidence"] if "evidence" not in outstanding else [])]
        if advice and status is OutcomeStatus.COMMITTED_PENDING:
            state["guidance"] = " ".join([
                "The rows are in the destination.", *advice, "Don't run this job again.",
                *(["Once the evidence is delivered the run succeeds, and the jobs that depend on it start by themselves, "
                   "without what was not sent."] if "evidence" in outstanding else [])])
        state["pending"] = outstanding if status is OutcomeStatus.COMMITTED_PENDING else []
        kept[RUN_STATE_KEY] = state
    if isinstance(said.get(EGRESS_PROXY_ATTRIBUTE), str):
        kept[EGRESS_PROXY_ATTRIBUTE] = _end(said[EGRESS_PROXY_ATTRIBUTE], _LAST_TEXT)
    sent = _parameters(outcome) if parameters else {}
    return replace(
        outcome,
        envelope=replace(
            outcome.envelope, extra_attributes=json.dumps(kept, sort_keys=True).encode("utf-8") if kept else b""),
        status=status, error=error, metrics={}, artifact_refs=[], produced_datasets=[], downstream_signals=signals,
        outputs={**sent, "artio_orchestra_shortened": (
            "too large to report in full: {} outputs, {} artifacts and {} datasets are left out".format(
                len(outcome.outputs) - len(sent), len(outcome.artifact_refs), len(outcome.produced_datasets)))},
    )


def _start(text: str) -> str:
    return text if len(text) <= 60 else text[:60] + "..."


def _object(payload: bytes) -> Dict[str, Any]:
    try:
        document = json.loads(payload) if payload else {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return document if isinstance(document, dict) else {}
