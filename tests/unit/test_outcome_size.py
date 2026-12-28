"""An outcome that Kafka refuses as too large goes out shorter, and always goes out."""

import json
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from artio_orchestra_agent.governance import GovernanceEvidenceCollector
from artio_orchestra_core import OutcomeStatus
from artio_orchestra_identity.own_link import attributes_json
from artio_orchestra_kafka import TopicNames
from artio_orchestra_kafka.kafka_bus import MessageTooLarge
from artio_orchestra_kafka.outcome_size import publish_outcome, shorter
from artio_orchestra_agent import evidence as evidence_cli
from artio_orchestra_master.dispatch_outbox import DispatchPublisher, DispatchPublisherRun
from tests.unit.test_committed_pending import CODEC, SIGNER, Master, committed_pending_run, signed_bundle
from tests.unit.test_master_api import headers
from tests.unit.test_retention_safety import OLD, outcome

LIMIT = 1_000_000


class Limited:
    """A bus that takes a message of up to a million bytes, as Kafka does."""

    def __init__(self, bus=None) -> None:
        self.bus, self.sent = bus, []

    def publish(self, topic, key, value):
        if len(value) > LIMIT:
            raise MessageTooLarge("Message size too large")
        self.sent.append(value)
        if self.bus is not None:
            self.bus.publish(topic, key, value)


def ended(status, bundle=None, state=None, **kept):
    attributes = {}
    if bundle is not None:
        attributes["artio_orchestra_evidence"] = {"schema_version": "1.0.0", "attestation": {}, "bundle": bundle}
    if state is not None:
        attributes["artio_orchestra_run_state"] = state
    run = outcome(status, OLD)
    return replace(run, envelope=replace(run.envelope, extra_attributes=attributes_json(attributes)), **kept)


def sent(run):
    bus = Limited()
    published = publish_outcome(bus, CODEC, "topic", "finance", run)
    assert len(bus.sent) == 1
    arrived = CODEC.decode_outcome(bus.sent[0])
    assert arrived.status is published.status
    return arrived, json.loads(arrived.envelope.extra_attributes or b"{}")


@pytest.mark.parametrize("letter", ("a", "€", "\U0001f600", "\x01"))
@pytest.mark.parametrize("bundle", (None, {"text": "x" * 500_000}))
def test_all_the_outputs_together_have_one_limit(letter, bundle) -> None:
    outputs = {"stdout": letter * 900_000, "stderr": letter * 900_000, "short": "all of it",
               **{"more-{}".format(number): letter * 60_000 for number in range(40)}}
    arrived, attributes = sent(ended(OutcomeStatus.FAILED, bundle, {}, outputs=outputs, error=letter * 900_000 + "why"))

    assert arrived.error.endswith("why") and arrived.outputs["short"] == "all of it"
    assert arrived.outputs["stdout"].endswith(letter)
    assert ("bundle" in attributes.get("artio_orchestra_evidence", {})) is (bundle is not None)


def test_a_great_many_outputs(tmp_path) -> None:
    arrived, _ = sent(ended(OutcomeStatus.FAILED, outputs={"output-{:06}".format(n): "x" * 20 for n in range(60_000)}))

    assert arrived.outputs["artio_orchestra_outputs_left_out"].endswith("of 60000")


@pytest.mark.parametrize(("status", "ends"), (
    (OutcomeStatus.SUCCESS, OutcomeStatus.COMMITTED_PENDING),
    (OutcomeStatus.COMMITTED_PENDING, OutcomeStatus.COMMITTED_PENDING),
    (OutcomeStatus.FAILED, OutcomeStatus.FAILED),
))
def test_a_bundle_that_never_fits_leaves_how_the_run_ended(status, ends) -> None:
    state = {"native_run_id": "r-1", "repeatable": True, "guidance": "g" * 9_000}
    if status is OutcomeStatus.FAILED:
        state["rows_must_not_be_resent"] = False
    run = ended(status, {"text": "x" * 1_200_000}, state, outputs={"stdout": "x"}, downstream_signals=["ledger.ready"])

    arrived, attributes = sent(run)

    assert arrived.status is ends
    said = attributes["artio_orchestra_run_state"]
    assert said["rows_must_not_be_resent"] is (status is not OutcomeStatus.FAILED)
    assert said["repeatable"] is True and said["native_run_id"] == "r-1" and said["bundle_received"] is False
    assert "bundle has 1200" in said["evidence_error"] and "too large" in said["evidence_error"]
    assert said["pending"] == ([] if ends is OutcomeStatus.FAILED else ["evidence"])
    assert "artio_orchestra_evidence" not in attributes


def test_the_last_form_is_small_whatever_was_in_it() -> None:
    much = "\U0001f600" * 300_000
    run = ended(
        OutcomeStatus.FAILED, {much: much}, {name: much for name in ("guidance", "evidence_error", "native_run_id")},
        error=much, outputs={much: much}, artifact_refs=[much], produced_datasets=[much], downstream_signals=[much] * 9,
        metrics={much: 1.0})

    *_, last = shorter(run)

    assert len(CODEC.encode(last)) < 32_768


def test_half_a_character_is_the_only_thing_that_is_escaped() -> None:
    document = {"half": "\ud83d", "whole": "€" * 1000}

    sent_as = attributes_json(document)

    assert len(sent_as) < 3_100 and json.loads(sent_as) == document


def test_a_bundle_counts_as_it_is_sent(tmp_path) -> None:
    collector = GovernanceEvidenceCollector(maximum_bytes=10_000, signer=SIGNER)
    # 1e15 is four letters in the file, and eighteen as it is sent.
    with pytest.raises(ValueError, match="durable URI"):
        collector.attest({"numbers": [1e15] * 1_000})

    assert "bundle" in collector.attest({"numbers": [1.5] * 1_000})


def test_a_delivered_bundle_that_is_too_large_with_its_runs_output_still_arrives(postgres_dsn, tmp_path) -> None:
    """It was tried again every fifteen seconds, without end."""
    master = Master(postgres_dsn)
    run = committed_pending_run(master, tmp_path)
    with master.states._connection:
        master.states._connection.execute(
            "UPDATE scheduler_runs SET outputs_json = %s", (json.dumps({"stdout": "x" * 900_000}),))
    path = tmp_path / "bundle.json"
    # Within the limit as it is sent, and over it in escapes.
    path.write_text(json.dumps(signed_bundle(run.envelope.correlation_id, delivery={
        "data": "committed", "rows_must_not_be_resent": True, "guidance": "€" * 160_000}), ensure_ascii=False))
    response = master.client.post(
        "/projects/finance/runs/{}/evidence".format(run.run_id), headers=headers(),
        json=evidence_cli.signed_submission(path, SIGNER))
    assert response.status_code == 202, response.text

    published = DispatchPublisher(master.outbox, Limited(master.bus), codec=CODEC).run_once(datetime.now(timezone.utc))
    master.consumer.process_once()

    assert published == DispatchPublisherRun(1, 1, 0)
    assert master.run(run.run_id)["status"] == "SUCCESS"


def test_only_an_outcome_is_made_shorter(postgres_dsn) -> None:
    assert TopicNames.is_outcomes(TopicNames.outcomes("xogta"))
    assert not TopicNames.is_outcomes(TopicNames.work("xogta", "finance"))
