"""An outcome that Kafka refuses as too large goes out shorter, and always goes out."""

import json
from dataclasses import replace
from datetime import datetime, timezone

import pytest

from artio_orchestra_agent.governance import GovernanceEvidenceCollector
from artio_orchestra_agent.governance import GovernanceHandoffManager
from artio_orchestra_agent.drivers import InterruptibleLocalCommandDriver
from artio_orchestra_core import ActionEvent, ActionType, JobAction, OutcomeStatus
from artio_orchestra_core.outcome_attributes import EVIDENCE_KEY, RUN_STATE_KEY
from artio_orchestra_identity.own_link import attributes_json
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_kafka.kafka_bus import MessageTooLarge
from artio_orchestra_kafka.outcome_size import publish_outcome, shorter
from artio_orchestra_agent import evidence as evidence_cli
from artio_orchestra_master.actions import NotificationEnqueuer
from artio_orchestra_master.dispatch_outbox import DispatchPublisher, DispatchPublisherRun
from tests.unit.test_committed_pending import CODEC, SIGNER, Master, committed_pending_run, signed_bundle, spool
from tests.unit.test_master_api import headers
from tests.unit.test_retention_safety import OLD, outcome
from tests.unit.test_rows_that_may_have_committed import LEAVES_A_LARGE_BUNDLE, agent, governed, publish, to_its_end

LIMIT = 1_000_000


class Limited:
    """A bus that takes a message of up to a million bytes, as Kafka does."""

    def __init__(self, bus=None, limit=LIMIT) -> None:
        self.bus, self.sent, self.limit = bus, [], limit

    def publish(self, topic, key, value):
        if len(value) > self.limit:
            raise MessageTooLarge("Message size too large")
        self.sent.append(value)
        if self.bus is not None:
            self.bus.publish(topic, key, value)


def ended(status, bundle=None, state=None, **kept):
    attributes = {}
    if bundle is not None:
        attributes[EVIDENCE_KEY] = {"schema_version": "1.0.0", "attestation": {}, "bundle": bundle}
    if state is not None:
        attributes[RUN_STATE_KEY] = state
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
    assert ("bundle" in attributes.get(EVIDENCE_KEY, {})) is (bundle is not None)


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
    said = attributes[RUN_STATE_KEY]
    assert said["rows_must_not_be_resent"] is (status is not OutcomeStatus.FAILED)
    assert said["repeatable"] is True and said["native_run_id"] == "r-1" and said["bundle_received"] is False
    assert "bundle has 1200" in said["evidence_error"] and "too large" in said["evidence_error"]
    assert said["pending"] == ([] if ends is OutcomeStatus.FAILED else ["evidence"])
    assert EVIDENCE_KEY not in attributes
    assert arrived.downstream_signals == ["ledger.ready"]


@pytest.mark.parametrize(("exit_code", "ends"), ((0, OutcomeStatus.COMMITTED_PENDING), (1, OutcomeStatus.FAILED)))
def test_the_evidence_that_the_agent_collects_is_the_evidence_that_is_left_out(tmp_path, monkeypatch, exit_code, ends) -> None:
    """From the job to the message: the keys are the Agent's own."""
    bundle = signed_bundle("c-1", delivery={"data": "not_committed", "rows_must_not_be_resent": False})
    bus = InMemoryBus()
    publish(bus, governed(code=LEAVES_A_LARGE_BUNDLE.format(
        bundle=json.dumps(bundle), letter="a", size=510_000).replace("sys.exit(1)", "sys.exit({})".format(exit_code))))
    limited = Limited(limit=400_000)
    publish_to = bus.publish
    monkeypatch.setattr(bus, "publish", lambda topic, key, value: (limited.publish(topic, key, value), publish_to(topic, key, value)))

    to_its_end(agent(bus, InterruptibleLocalCommandDriver(governance=GovernanceHandoffManager(spool(tmp_path)))))

    arrived = CODEC.decode_outcome(limited.sent[-1])
    said = json.loads(arrived.envelope.extra_attributes)
    assert arrived.status is ends and EVIDENCE_KEY not in said
    assert said[RUN_STATE_KEY]["bundle_received"] is False and "too large" in said[RUN_STATE_KEY]["evidence_error"]


def test_where_the_evidence_of_a_managed_job_lies_is_kept() -> None:
    pointer = {"schema_version": "1.0.0", "attestation": {"signature": "s"}, "transport": "URI", "evidence_uri": "s3://g/1.json"}
    run = ended(OutcomeStatus.SUCCESS, metrics={"m{}".format(n): 1.0 for n in range(100_000)}, outputs={"param.many": "x" * 700_000},
                produced_datasets=["d"])
    run = replace(run, envelope=replace(run.envelope, extra_attributes=attributes_json({EVIDENCE_KEY: pointer})))

    for form in shorter(run):
        assert json.loads(form.envelope.extra_attributes)[EVIDENCE_KEY] == pointer


def test_a_parameter_is_sent_whole_or_the_run_is_no_success() -> None:
    """A job that depends on this one runs with it."""
    day = {"param.business_date": "2026-12-27", "param.account_ids": ",".join(str(100_000 + n) for n in range(10_000))}
    signals = ["s" * 90] * 15_000

    arrived, _ = sent(ended(OutcomeStatus.SUCCESS, outputs={"stdout": "x" * 900_000, "stderr": "y" * 900_000, **day}))
    assert arrived.status is OutcomeStatus.SUCCESS and day.items() <= arrived.outputs.items()

    arrived, _ = sent(ended(OutcomeStatus.FAILED, {"text": "x" * 1_200_000}, {}, outputs=day))
    assert day.items() <= arrived.outputs.items()

    arrived, attributes = sent(ended(OutcomeStatus.SUCCESS, outputs={**day, "param.huge": "x" * 1_100_000}))
    assert arrived.status is OutcomeStatus.COMMITTED_PENDING and attributes[RUN_STATE_KEY]["rows_must_not_be_resent"] is True
    assert not [name for name in arrived.outputs if name.startswith("param.")]
    assert "3 parameters (param.account_ids, param.business_date, param.huge)" in arrived.error
    said = attributes[RUN_STATE_KEY]
    assert said["pending"] == [] and "with Run now, and give them these. Don't run this job again." in said["guidance"]

    arrived, _ = sent(ended(OutcomeStatus.SUCCESS, outputs=day, downstream_signals=signals))
    assert arrived.status is OutcomeStatus.COMMITTED_PENDING and arrived.downstream_signals == []
    assert "15000 signals (sss" in arrived.error and day.items() <= arrived.outputs.items()


def test_the_last_form_is_small_whatever_was_in_it() -> None:
    much = "\U0001f600" * 300_000
    run = ended(
        OutcomeStatus.FAILED, {much: much}, {name: much for name in ("guidance", "evidence_error", "native_run_id")},
        error=much, outputs={much: much}, artifact_refs=[much], produced_datasets=[much], downstream_signals=[much] * 9,
        metrics={much: 1.0})

    *_, last = shorter(run)

    assert len(CODEC.encode(last)) < 65_536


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


@pytest.mark.parametrize("governed_run", (False, True))
def test_the_alert_says_which_signals_are_missing_and_asks_for_a_bundle_only_where_there_is_one(governed_run) -> None:
    run = ended(OutcomeStatus.SUCCESS, {"text": "x" * 1_200_000} if governed_run else None,
                downstream_signals=["ledger.{:05}".format(n) for n in range(100_000)])
    arrived, _ = sent(run)
    alerts = []

    class Outbox:
        enqueue = staticmethod(alerts.append)

    NotificationEnqueuer(Outbox())(JobAction(ActionEvent.FAILURE, ActionType.NOTIFY, parameters={"channel": "ops"}), arrived, 0)

    [alert] = alerts
    assert "100000 signals (ledger.00000, ledger.00001, ledger.00002, ...) were not sent" in alert.message
    assert "Start the jobs that wait for them with Run now" in alert.message
    assert ("submit the bundle" in alert.message) is governed_run
    assert ("start by themselves, without what was not sent" in alert.message) is governed_run


@pytest.mark.parametrize("status", (OutcomeStatus.SUCCESS, OutcomeStatus.FAILED))
@pytest.mark.parametrize("what", ("state", "pointer", "signals", "all"))
def test_the_last_form_is_small_whatever_the_run_had(status, what) -> None:
    """Nothing in it has a size that somebody else decides."""
    state = {"rows_must_not_be_resent": status is OutcomeStatus.SUCCESS, "data": "committed"}
    pointer = {"schema_version": "1.0.0", "transport": "URI", "evidence_uri": "s3://g/1.json"}
    signals = []
    if what in ("state", "all"):
        state.update({"key-{}".format(number): "x" * 100 for number in range(20_000)})
    if what in ("pointer", "all"):
        pointer["context"] = {"dataset_id": "d" * 1_200_000}
    if what in ("signals", "all"):
        signals = [""] * 1_100_000
    run = ended(status, outputs={"param.day": "2027-01-02"}, downstream_signals=signals)
    run = replace(run, envelope=replace(run.envelope, extra_attributes=attributes_json(
        {EVIDENCE_KEY: pointer, RUN_STATE_KEY: state})))

    arrived, attributes = sent(run)

    assert len(CODEC.encode(list(shorter(run))[-1])) < 200_000
    assert attributes[RUN_STATE_KEY]["rows_must_not_be_resent"] is (status is OutcomeStatus.SUCCESS)
    lost = what != "state"
    assert arrived.status is (OutcomeStatus.COMMITTED_PENDING if lost and status is OutcomeStatus.SUCCESS else status)
    if what in ("pointer", "all"):
        assert EVIDENCE_KEY not in attributes
        assert "where the evidence lies has 1200" in attributes[RUN_STATE_KEY]["evidence_error"]
    else:
        assert attributes[EVIDENCE_KEY] == pointer
