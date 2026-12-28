"""An outcome that Kafka refuses as too large, made to fit.

How a run ended must arrive: an outcome that no attempt can send leaves its
run open for ever, and with it the job. So it goes out shorter, step by step:
first what is there for reading only, at last everything but how it ended.
"""

import json
import logging
from dataclasses import replace
from typing import Any, Dict, Iterator, Optional

from artio_orchestra_core import Outcome, OutcomeStatus

from artio_orchestra_kafka.kafka_bus import MessageTooLarge

LOGGER = logging.getLogger(__name__)

#: What is kept of the end of a job's error, of all its outputs together, and
#: of its lists of artifacts and datasets together. It says last how it ended.
SHORTENED_BYTES = 32_768
#: What is kept of each text in the last form.
_LAST_TEXT = 1024

_EVIDENCE = "artio_orchestra_evidence"
_RUN_STATE = "artio_orchestra_run_state"
_EGRESS_PROXY = "artio_orchestra_egress_proxy"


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
    """The outcome in fewer and fewer bytes. The last has a few KiB, whatever
    was in it."""
    texts = replace(
        outcome, error=_end(outcome.error, SHORTENED_BYTES) if outcome.error else outcome.error,
        outputs=_outputs(outcome.outputs))
    yield texts
    yield _without_long_lists(texts)
    yield _how_it_ended(outcome)


def _end(text: str, limit: int) -> str:
    # In bytes, as Kafka counts: a character can take four.
    encoded = text.encode("utf-8", "replace")
    if len(encoded) <= limit:
        return text
    return "...[artio-orchestra: too large to report in full; the last {} bytes follow]\n{}".format(
        limit, encoded[-limit:].decode("utf-8", "ignore"))


def _outputs(outputs: Dict[str, str]) -> Dict[str, str]:
    """All of them within one limit, the shortest first: what a short one
    leaves goes to the long ones."""
    left, kept = SHORTENED_BYTES, {}
    in_order = sorted(outputs, key=lambda name: len(outputs[name]))
    for number, name in enumerate(in_order):
        left -= len(name.encode("utf-8", "replace"))
        if left <= 0:
            kept["artio_orchestra_outputs_left_out"] = "{} of {}".format(len(outputs) - number, len(outputs))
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


def _how_it_ended(outcome: Outcome) -> Outcome:
    """The status, and what is acted on: whether the rows may be sent again. A
    run whose evidence cannot be sent has not succeeded without it: it is
    committed, and its evidence is pending."""
    said = _object(outcome.envelope.extra_attributes)
    evidence, state = said.get(_EVIDENCE), said.get(_RUN_STATE)
    status = outcome.status
    left_out = "too large for one message of Kafka, and left out: {} outputs, {} artifacts, {} datasets, {} signals".format(
        len(outcome.outputs), len(outcome.artifact_refs), len(outcome.produced_datasets), len(outcome.downstream_signals))
    kept: Dict[str, Any] = {}
    if isinstance(evidence, dict) and "bundle" not in evidence:
        kept[_EVIDENCE] = evidence  # it says where the bundle is, and is small
    if isinstance(evidence, dict) or isinstance(state, dict):
        outstanding = [
            item for item in ("checkpoint", "evidence", "archive")
            if isinstance(state, dict) and isinstance(state.get("pending"), list) and item in state["pending"]]
        state = {
            name: value if isinstance(value, bool) else _end(value, _LAST_TEXT)
            for name, value in (state if isinstance(state, dict) else {}).items() if isinstance(value, (bool, str))
        }
        if isinstance(evidence, dict) and "bundle" in evidence:
            if status is OutcomeStatus.SUCCESS:
                status = OutcomeStatus.COMMITTED_PENDING
            state.setdefault("rows_must_not_be_resent", True)
            state.update({
                "bundle_received": False, "evidence": "failed",
                "evidence_error": "the evidence bundle has {} bytes, and was too large for one message of Kafka".format(
                    len(json.dumps(evidence["bundle"], ensure_ascii=False).encode("utf-8", "replace"))),
            })
            outstanding = [*outstanding, *(["evidence"] if "evidence" not in outstanding else [])]
        state["pending"] = outstanding if status is OutcomeStatus.COMMITTED_PENDING else []
        kept[_RUN_STATE] = state
    if isinstance(said.get(_EGRESS_PROXY), str):
        kept[_EGRESS_PROXY] = _end(said[_EGRESS_PROXY], _LAST_TEXT)
    return replace(
        outcome,
        envelope=replace(
            outcome.envelope, extra_attributes=json.dumps(kept, sort_keys=True).encode("utf-8") if kept else b""),
        status=status, error=_end(outcome.error, 4 * _LAST_TEXT) if outcome.error else outcome.error,
        metrics={}, outputs={"artio_orchestra_shortened": left_out},
        artifact_refs=[], produced_datasets=[], downstream_signals=[],
    )


def _object(payload: bytes) -> Dict[str, Any]:
    try:
        document = json.loads(payload) if payload else {}
    except (UnicodeDecodeError, json.JSONDecodeError):
        return {}
    return document if isinstance(document, dict) else {}
