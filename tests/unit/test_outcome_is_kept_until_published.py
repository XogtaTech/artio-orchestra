"""A finished job is not run again because its outcome could not be published.

The Agent keeps the outcome in its journal before it publishes it. Whoever has
the dispatch next, this process or another, publishes what is there.
"""

import json
from dataclasses import replace
from datetime import datetime, timezone

import psycopg
import pytest

from artio_orchestra_agent import DriverResult, PostgresExecutionStore
from artio_orchestra_agent.governance import EVIDENCE_KEY, GovernanceHandoffManager
from artio_orchestra_core import CancelExecution, OutcomeStatus, RuntimeType, TriggerContext, TriggerType
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_kafka.kafka_bus import MessageTooLarge
from artio_orchestra_kafka.postgres_bus import PostgresBus
from tests.unit.test_committed_pending import CODEC, signed_bundle, spool
from tests.unit.test_resumable_delivery import SingleDeliveryBus, work_request
from tests.unit.test_rows_that_may_have_committed import agent, governed, publish

NOW = datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc)
OUTCOMES = TopicNames.outcomes("xogta")


class Job:
    """Counts how often it is run; every run succeeds on the second look."""

    SUPPORTED_RUNTIMES = frozenset({RuntimeType.PYTHON})

    def __init__(self, handoffs=None, bundle=None) -> None:
        self.runs = 0
        self._running = {}
        self._handoffs = handoffs
        self._bundle = bundle

    def advance(self, plan):
        if plan.message_id not in self._running:
            self.runs += 1
            self._running[plan.message_id] = (
                self._handoffs.prepare_local(plan)[1] if self._handoffs is not None else None)
            return None
        handoff = self._running.pop(plan.message_id)
        if handoff is not None:
            handoff.evidence_path.write_text(json.dumps(self._bundle))
        return DriverResult(exit_code=0, outputs={"stdout": "rows in\n"}, governance_handoff=handoff)

    def cancel(self, message_id: str) -> None:
        self._running.pop(message_id, None)


def final_outcomes_fail(bus, monkeypatch, times: int = 1):
    """The next final outcomes don't get onto the bus."""
    publish_to = bus.publish
    left = [times]

    def fails(topic, key, value):
        if topic == OUTCOMES and left[0] and CODEC.decode_outcome(value).ended_at is not None:
            left[0] -= 1
            raise ConnectionError("the broker does not answer")
        return publish_to(topic, key, value)

    monkeypatch.setattr(bus, "publish", fails)


def finals(bus):
    out = []
    while (record := bus.poll(OUTCOMES, "test")) is not None:
        bus.acknowledge(record, "test")
        outcome = CODEC.decode_outcome(record.value)
        if outcome.status is not OutcomeStatus.RUNNING:
            out.append(outcome)
    return out


@pytest.mark.parametrize("journal", (True, False))
def test_the_same_process_publishes_it_and_does_not_run_the_job_again(postgres_dsn, monkeypatch, journal) -> None:
    bus, job = SingleDeliveryBus(), Job()
    publish(bus, work_request())
    consumer = agent(bus, job, PostgresExecutionStore(postgres_dsn) if journal else None)
    assert consumer.process_once() is None
    final_outcomes_fail(bus, monkeypatch)
    with pytest.raises(ConnectionError):
        consumer.process_once()
    assert bus.acknowledged == []

    assert consumer.process_once().status is OutcomeStatus.SUCCESS

    assert job.runs == 1
    assert [outcome.status for outcome in finals(bus)] == [OutcomeStatus.SUCCESS]
    assert consumer.process_once() is None


def test_the_next_process_publishes_it_with_its_evidence(tmp_path, postgres_dsn, monkeypatch) -> None:
    """The evidence was collected, signed and removed from the spool before."""
    bus, request, store = InMemoryBus(), governed(), PostgresExecutionStore(postgres_dsn)
    publish(bus, request)
    bundle = signed_bundle(request.envelope.message_id)
    first = agent(bus, Job(GovernanceHandoffManager(spool(tmp_path)), bundle), store)
    assert first.process_once() is None
    final_outcomes_fail(bus, monkeypatch)
    with pytest.raises(ConnectionError):
        first.process_once()
    kept = store.get(request.envelope.message_id)
    # An Agent before v1.7.0 acknowledges a COMPLETED dispatch without a word.
    assert kept.status == "ACTIVE"
    assert store.purge_completed(datetime(2100, 1, 1, tzinfo=timezone.utc)) == 0

    job = Job()
    outcome = agent(bus, job, PostgresExecutionStore(postgres_dsn)).process_once()

    assert job.runs == 0
    assert outcome == CODEC.decode_outcome(kept.final_outcome)
    [published] = finals(bus)
    assert published.status is OutcomeStatus.SUCCESS
    assert published.outputs["stdout"] == "rows in\n"
    assert json.loads(published.envelope.extra_attributes)[EVIDENCE_KEY]["bundle"] == bundle
    row = store.get(request.envelope.message_id)
    assert (row.status, row.final_outcome) == ("COMPLETED", None)


def test_an_agent_that_stops_after_publishing_sends_the_same_outcome_again(postgres_dsn, monkeypatch) -> None:
    """The Master knows an outcome by its message id."""
    bus, store = InMemoryBus(), PostgresExecutionStore(postgres_dsn)
    publish(bus, work_request())
    consumer = agent(bus, Job(), store)
    assert consumer.process_once() is None
    monkeypatch.setattr(store, "complete", lambda *arguments: (_ for _ in ()).throw(ConnectionError("gone")))
    with pytest.raises(ConnectionError):
        consumer.process_once()

    job = Job()
    assert agent(bus, job, PostgresExecutionStore(postgres_dsn)).process_once() is not None

    assert job.runs == 0
    first, second = finals(bus)
    assert first == second


def test_a_control_file_is_marked_used_before_the_outcome_goes_out(tmp_path, postgres_dsn, monkeypatch) -> None:
    """The next process doesn't know which file released the run."""
    (tmp_path / "day.ctl").write_text("{}")
    bus, request = InMemoryBus(), work_request()
    publish(bus, replace(request, trigger_context=TriggerContext(
        trigger_type=TriggerType.FILE_WATCH, triggered_at=NOW, scheduled_for=NOW,
        details={"watch_path": str(tmp_path), "file_pattern": "*.ctl", "marker": "json"})))
    consumer = agent(bus, Job(), PostgresExecutionStore(postgres_dsn))
    assert consumer.process_once() is None
    final_outcomes_fail(bus, monkeypatch)
    with pytest.raises(ConnectionError):
        consumer.process_once()

    assert [path.name for path in tmp_path.iterdir()] == ["day.ctl.used"]


@pytest.mark.parametrize("published", (True, False))
def test_a_dispatch_held_here_that_ended_in_another_replica_is_held_no_longer(tmp_path, postgres_dsn, published) -> None:
    bus, request, store = InMemoryBus(), work_request(), PostgresExecutionStore(postgres_dsn)
    publish(bus, replace(request, trigger_context=TriggerContext(
        trigger_type=TriggerType.FILE_WATCH, triggered_at=NOW, scheduled_for=NOW,
        details={"watch_path": str(tmp_path), "file_pattern": "*.csv"})))
    consumer = agent(bus, Job(), store)
    assert consumer.process_once() is None  # waits for its file
    message_id = request.envelope.message_id
    store.start(message_id, request.schedule_instance_id, request.launch_spec.runtime_type, NOW)
    if published:
        store.complete(message_id, NOW)
    else:
        store.finish(message_id, CODEC.encode(consumer._reporter.finished(
            request, request.schedule_instance_id, NOW, NOW, DriverResult(exit_code=0))))

    consumer.process_once()

    assert consumer._waiting == {}
    assert store.get(message_id).status == "COMPLETED"


def test_a_cancelled_job_whose_outcome_was_not_published_stays_cancelled(postgres_dsn, monkeypatch) -> None:
    bus, request = InMemoryBus(), work_request()
    publish(bus, request)
    consumer = agent(bus, Job(), PostgresExecutionStore(postgres_dsn))
    assert consumer.process_once() is None
    final_outcomes_fail(bus, monkeypatch)
    with pytest.raises(ConnectionError):
        consumer.cancel_execution(CancelExecution(
            command_id="22222222-2222-4222-8222-222222222222", tenant_id="xogta", project_id="finance",
            job_id=request.job_id, run_id=request.schedule_instance_id,
            target_message_id=request.envelope.message_id, target_agent_id="finance-agent-a",
            requested_by="operator", requested_at=NOW, reason="wrong day"))

    job = Job()
    outcome = agent(bus, job, PostgresExecutionStore(postgres_dsn)).process_once()

    assert (outcome.status, job.runs) == (OutcomeStatus.CANCELLED, 0)


@pytest.mark.parametrize("much", ({}, {"downstream_signals": ["s" * 90] * 15_000}, {"artifact_refs": ["s3://b/" + "a" * 90] * 15_000}, {
    "produced_datasets": ["d" * 90] * 15_000, "metrics": {"m{}".format(n): 1.0 for n in range(60_000)}}))
def test_an_outcome_too_large_for_kafka_goes_out_with_the_end_of_the_output(postgres_dsn, monkeypatch, much) -> None:
    """Kafka refuses it however often it is sent, so its run never ended."""
    class Chatty(Job):
        def advance(self, plan):
            result = super().advance(plan)
            return result and replace(
                result, exit_code=1, outputs={"stdout": "x" * 1_000_000}, error="y" * 1_000_000 + "why",
                **{"downstream_signals": ["ledger.ready"], **much})

    bus, request = InMemoryBus(), governed()
    publish(bus, request)
    publish_to = bus.publish

    def limited(topic, key, value):
        if len(value) > 1_000_000:
            raise MessageTooLarge("Message size too large")
        return publish_to(topic, key, value)

    monkeypatch.setattr(bus, "publish", limited)
    consumer = agent(bus, Chatty(), PostgresExecutionStore(postgres_dsn))
    assert consumer.process_once() is None

    assert consumer.process_once() is not None

    [outcome] = finals(bus)
    assert outcome.status is OutcomeStatus.FAILED
    assert outcome.error.endswith("why") and "too large to report" in outcome.error
    if "downstream_signals" in much:  # nothing shorter than how it ended has room
        assert "15000 signals" in outcome.outputs["artio_orchestra_shortened"]
        return
    assert len(outcome.outputs["stdout"]) < 40_000
    assert outcome.downstream_signals == ["ledger.ready"]
    assert ("artio_orchestra_shortened" in outcome.outputs) is bool(much)


# ── the journal's table ────────────────────────────────────────────────────


def journal_of_v1_6_7(dsn: str) -> None:
    PostgresExecutionStore(dsn).close()
    with psycopg.connect(dsn, autocommit=True) as connection:
        connection.execute("ALTER TABLE agent_executions DROP COLUMN final_outcome")


@pytest.mark.parametrize("by", ("agent", "master"))
def test_a_journal_from_before_gains_the_column_whoever_starts_first(postgres_dsn, by) -> None:
    journal_of_v1_6_7(postgres_dsn)
    if by == "master":
        PostgresBus(postgres_dsn, idle_pause_seconds=0.0, agent_journal=True).close()
    else:
        PostgresExecutionStore(postgres_dsn).close()
    with psycopg.connect(postgres_dsn) as connection:
        assert connection.execute("SELECT final_outcome FROM agent_executions").fetchall() == []


def test_the_first_outcome_kept_for_a_dispatch_is_the_one_published(postgres_dsn) -> None:
    store = PostgresExecutionStore(postgres_dsn)
    store.start("m-1", "run-1", RuntimeType.PYTHON, NOW)

    assert store.finish("m-1", b"first") == b"first"
    assert store.finish("m-1", b"second") == b"first"
    store.complete("m-1", NOW)
    assert store.finish("m-1", b"third") is None  # it has ended: nothing more to publish
    assert store.get("m-1").final_outcome is None
