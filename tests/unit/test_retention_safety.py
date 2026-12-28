"""What a purge must not take, for the tables where age alone does not decide
(docs/retention.md, "When a row may go")."""

import json
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path

import psycopg
import pytest

from artio_orchestra_agent import (
    DriverRegistry,
    DriverResult,
    LocalCommandDriver,
    ManagedServiceDriver,
    OutcomeReporter,
    WorkConsumer,
)
from artio_orchestra_agent import evidence as evidence_cli
from artio_orchestra_agent.cancellation import CancellationConsumer
from artio_orchestra_agent.managed_aws_clients import LambdaManagedClient
from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
from artio_orchestra_core import ContractCodec, OutcomeStatus, RuntimeType
from artio_orchestra_kafka import ConsumerRetryCoordinator, ConsumerRetrySettings, InMemoryBus, TopicNames
from artio_orchestra_kafka.postgres_bus import PostgresBus
from artio_orchestra_kafka.postgres_retry import PostgresConsumerRetryStore
from artio_orchestra_master.app import MasterSettings, OutcomeConsumerApplication
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from tests.integration.test_remote_orchestration import remote_work
from tests.unit.test_cancellation import command
from tests.unit.test_committed_pending import SIGNER, Master, committed_pending_run, headers, signed_bundle
from tests.unit.test_scheduler_state_store import outcome

ROOT = Path(__file__).resolve().parents[2]
OLD = datetime(2026, 1, 1, tzinfo=timezone.utc)
CUTOFF = datetime(2026, 7, 1, tzinfo=timezone.utc)
FAR = datetime(2100, 1, 1, tzinfo=timezone.utc)


def _attempts(dsn):
    with psycopg.connect(dsn) as connection:
        return connection.execute(
            "SELECT schedule_instance_id, attempt_number FROM scheduler_run_attempts ORDER BY 1, 2").fetchall()


# --- scheduler_run_attempts


def test_a_run_takes_its_attempts_with_it_and_a_run_being_retried_keeps_them(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    for run_id in ("finished", "retrying"):
        store.record_outcome(outcome(OutcomeStatus.FAILED, OLD, run_id=run_id))
    first = store.get_run("finance", "retrying").attempts[0].attempt_id
    store.record_outcome(outcome(
        OutcomeStatus.SUCCESS, OLD + timedelta(hours=1), run_id="finished", attempt_number=1,
        parent_attempt_id=store.get_run("finance", "finished").attempts[0].attempt_id))
    # The second attempt is under way, so the run is not over, however old the first is.
    store.record_outcome(outcome(
        OutcomeStatus.RUNNING, OLD + timedelta(hours=1), run_id="retrying", attempt_number=1,
        parent_attempt_id=first))

    assert store.purge_runs(CUTOFF) == 1
    assert store.purge_orphaned_attempts(CUTOFF) == 0
    assert _attempts(postgres_dsn) == [("retrying", 0), ("retrying", 1)]
    assert [each.attempt_number for each in store.get_run("finance", "retrying").attempts] == [0, 1]


def test_attempts_orphaned_by_earlier_versions_go_once_old(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    for run_id, at in (("gone-1", OLD), ("gone-2", OLD), ("gone-lately", CUTOFF), ("kept", CUTOFF)):
        store.record_outcome(outcome(OutcomeStatus.SUCCESS, at, run_id=run_id))
    with psycopg.connect(postgres_dsn) as connection:  # as v1.6.6 purged a run
        connection.execute("DELETE FROM scheduler_runs WHERE run_id LIKE 'gone%'")

    assert store.purge_orphaned_attempts(CUTOFF, limit=1) == 1
    assert store.purge_orphaned_attempts(CUTOFF) == 1
    assert store.purge_orphaned_attempts(CUTOFF) == 0
    assert _attempts(postgres_dsn) == [("gone-lately", 0), ("kept", 0)]


def test_orphans_go_when_no_run_is_left_at_all(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    store.record_outcome(outcome(OutcomeStatus.SUCCESS, OLD))
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute("DELETE FROM scheduler_runs")
    assert store.purge_orphaned_attempts(CUTOFF) == 1


def test_processes_starting_together_upgrade_the_attempts_table_once(postgres_dsn) -> None:
    PostgresSchedulerStateStore(postgres_dsn).close()
    with psycopg.connect(postgres_dsn, autocommit=True) as connection:  # as v1.6.6 left it
        connection.execute("DROP INDEX idx_scheduler_run_attempts_updated_at")
        connection.execute(
            "UPDATE artio_orchestra_schema_versions SET version = 6 WHERE component = 'scheduler-state'")
        with ThreadPoolExecutor(6) as pool:
            list(pool.map(PostgresSchedulerStateStore, [postgres_dsn] * 6))
        assert connection.execute(
            "SELECT to_regclass('idx_scheduler_run_attempts_updated_at') IS NOT NULL").fetchone()[0]


def test_a_committed_pending_run_waits_for_its_evidence_however_old(postgres_dsn, tmp_path) -> None:
    master = Master(postgres_dsn)
    pending = committed_pending_run(master, tmp_path)
    master.states.record_outcome(outcome(OutcomeStatus.SUCCESS, OLD, run_id="finished"))
    # Orphans newer than the pending run are not held up by it.
    later = pending.ended_at + timedelta(days=1)
    master.states.record_outcome(outcome(OutcomeStatus.SUCCESS, later, run_id="orphan"))
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute("DELETE FROM scheduler_runs WHERE run_id = 'orphan'")

    assert master.states.purge_runs(FAR) == 1
    master.states.purge_orphaned_attempts(FAR)
    assert ("orphan", 0) not in _attempts(postgres_dsn)

    bundle_path = tmp_path / "retried.json"
    bundle_path.write_text(json.dumps(signed_bundle(pending.envelope.correlation_id)))
    response = master.client.post(
        "/projects/finance/runs/{}/evidence".format(pending.run_id),
        headers=headers(), json=evidence_cli.signed_submission(bundle_path, SIGNER))
    assert response.status_code == 202, response.text
    master.deliver_queued()
    assert master.run(pending.run_id)["status"] == "SUCCESS"
    assert master.states.current_state().outcomes[("finance", pending.job_id)] is OutcomeStatus.SUCCESS
    assert master.states.purge_runs(FAR) == 1


# --- artio_orchestra_bus_messages


def _bus(dsn, **options):
    return PostgresBus(dsn, idle_pause_seconds=0.0, **options)


def _values(dsn):
    with psycopg.connect(dsn) as connection:
        return [bytes(row[0]) for row in connection.execute(
            "SELECT payload FROM artio_orchestra_bus_messages ORDER BY offset_id")]


def test_a_message_somebody_still_has_to_process_stays_however_old(postgres_dsn) -> None:
    bus = _bus(postgres_dsn, lease_seconds=1)
    for value in (b"done", b"claimed", b"done early", b"pending"):
        bus.publish("work", "p", value)
    bus.acknowledge(bus.poll("work", "agent"), "agent")
    claimed = bus.poll("work", "agent")
    # Acknowledged past the claimed one, which holds the commit back.
    bus.acknowledge(bus.poll("work", "agent"), "agent")

    assert bus.purge_consumed_before(FAR) == 1
    assert _values(postgres_dsn) == [b"claimed", b"done early", b"pending"]
    # The Agent dies with the claim: its record is delivered again after the lease.
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute(
            "UPDATE artio_orchestra_bus_leases SET lease_expires_at = now() WHERE owner <> 'acked'")
    successor = _bus(postgres_dsn)
    again = successor.poll("work", "agent")
    assert (again.offset, again.value) == (claimed.offset, b"claimed")
    successor.acknowledge(again, "agent")
    assert successor.purge_consumed_before(FAR) == 2
    assert successor.poll("work", "agent").value == b"pending"


def test_an_idle_group_and_the_dead_letters_keep_their_messages(postgres_dsn) -> None:
    bus = _bus(postgres_dsn)
    bus.poll("work", "agent-away")  # known, and then gone for longer than the retention period
    bus.publish("work", "p", b"for the one that is away")
    bus.publish("dead-letter", "p", b"the only copy")
    bus.acknowledge(bus.poll("work", "agent-here"), "agent-here")

    assert bus.purge_consumed_before(FAR) == 0
    assert bus.poll("work", "agent-away").value == b"for the one that is away"
    assert _values(postgres_dsn) == [b"for the one that is away", b"the only copy"]


def test_consumed_messages_go_by_age_in_batches_across_topics(postgres_dsn) -> None:
    bus = _bus(postgres_dsn)
    for topic in ("a", "b"):
        for value in (b"1", b"2", b"3"):
            bus.publish(topic, "p", topic.encode() + value)
        for _ in range(3):
            bus.acknowledge(bus.poll(topic, "g"), "g")
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute(
            "UPDATE artio_orchestra_bus_messages SET published_at = %s WHERE payload NOT IN ('a3', 'b3')", (OLD,))

    # Messages from before they were published in order wait one more retention
    # period, so that an operator can look for one that was passed over.
    assert bus.purge_consumed_before(CUTOFF) == 0
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute(
            "COMMENT ON TRIGGER artio_orchestra_bus_publish_in_order ON artio_orchestra_bus_messages "
            "IS '2026-06-01T00:00:00Z'")
    assert [bus.purge_consumed_before(CUTOFF, limit=3) for _ in range(3)] == [3, 1, 0]
    assert _values(postgres_dsn) == [b"a3", b"b3"]
    with pytest.raises(ValueError, match="positive"):
        bus.purge_consumed_before(CUTOFF, limit=0)


def test_the_outcome_consumer_purges_the_bus_on_the_postgres_transport_only(postgres_dsn) -> None:
    from tests.secret_files import secret_file
    from tests.unit.test_master_app import environment

    values = environment()
    values.pop("ARTIO_ORCHESTRA_POSTGRES_DSN", None)
    settings = MasterSettings.from_environment({
        **values,
        "ARTIO_ORCHESTRA_REPOSITORY_ROOT": str(ROOT),
        "ARTIO_ORCHESTRA_TRANSPORT": "postgres",
        "ARTIO_ORCHESTRA_BUS_DATABASE_FILE": secret_file(postgres_dsn),
        "ARTIO_ORCHESTRA_POSTGRES_DSN_FILE": secret_file(postgres_dsn),
    })
    bus = _bus(postgres_dsn)
    application = OutcomeConsumerApplication(settings, bus=bus)
    try:
        bus.publish("t", "p", b"old")
        bus.acknowledge(bus.poll("t", "g"), "g")
        report = application._retention_coordinator.run_once(datetime.now(timezone.utc) + timedelta(days=31))
        assert report.purged["bus_messages"] == 1
        kafka = OutcomeConsumerApplication(replace(settings, transport="kafka"), bus=_bus(postgres_dsn))
        try:
            assert "bus_messages" not in kafka._retention_coordinator.run_once().purged
        finally:
            kafka.close()
    finally:
        application.close()


# --- agent_managed_results


def test_an_agent_back_after_the_retention_period_still_delivers_its_result(postgres_dsn) -> None:
    executions, results = PostgresExecutionStore(postgres_dsn), PostgresManagedResultStore(postgres_dsn)
    handles = {name: '{{"function_name":"f","request_id":"{}"}}'.format(name) for name in ("waiting", "done", "lost")}
    for handle in handles.values():
        results.put(handle, DriverResult(exit_code=0, outputs={"payload": "ok"}))
    for name in ("waiting", "done"):  # "lost": the Agent died before the journal had the handle
        executions.start(name, name, RuntimeType.LAMBDA, OLD)
        executions.attach_remote_handle(name, RuntimeType.LAMBDA, handles[name])
    executions.complete("done", OLD)

    assert results.purge_completed(FAR) == 2
    # A new Agent process, with nothing in memory, reads it by the journal's handle.
    restarted = LambdaManagedClient(client=None, result_store=PostgresManagedResultStore(postgres_dsn))
    assert restarted.fetch_result(executions.get("waiting").remote_handle).outputs == {"payload": "ok"}


def test_a_result_outlives_an_agent_that_stops_before_reporting_it(postgres_dsn) -> None:
    codec, bus, invocations = ContractCodec(ROOT), InMemoryBus(), []
    work = remote_work()
    work = replace(work, launch_spec=replace(
        work.launch_spec, runtime_type=RuntimeType.LAMBDA, target_ref={"function_name": "ledger"}))
    bus.publish(TopicNames.work("xogta", "finance"), "finance", codec.encode(work))

    class Lambda:
        def invoke(self, **request):
            invocations.append(request)
            return {"StatusCode": 200, "Payload": b"42", "ResponseMetadata": {"RequestId": "r-1"}}

    class Stops(OutcomeReporter):
        def finished(self, *_, **__):
            raise SystemExit("the Agent was stopped")

    def agent(reporter):
        """A new Agent process: only the database carries over."""
        executions = PostgresExecutionStore(postgres_dsn)
        remote = ManagedServiceDriver(
            {RuntimeType.LAMBDA: LambdaManagedClient(Lambda(), PostgresManagedResultStore(postgres_dsn))}, executions)
        drivers = DriverRegistry()
        drivers.register(remote.runtime_types, remote)
        return WorkConsumer(
            "finance-agent-a", "xogta", "finance", bus, codec, LocalCommandDriver(),
            reporter("finance-agent-a", bus, codec, tenant_id="xogta"),
            driver_registry=drivers, execution_store=executions)

    results = PostgresManagedResultStore(postgres_dsn)
    for _ in range(2):  # once after the call itself, once after reading the stored result
        with pytest.raises(SystemExit):
            agent(Stops).process_once()
        assert results.purge_completed(FAR) == 0
    final = agent(OutcomeReporter).process_once()
    assert (final.status, final.outputs["payload"]) == (OutcomeStatus.SUCCESS, "42")
    assert len(invocations) == 1
    assert results.purge_completed(FAR) == 1  # reported and journalled, so done with


# --- agent_consumer_retries


def test_a_poison_message_keeps_its_count_until_it_is_in_the_dead_letters(postgres_dsn) -> None:
    codec, bus = ContractCodec(ROOT), _bus(postgres_dsn)
    store = PostgresConsumerRetryStore(postgres_dsn)
    calls = []

    class Handler:
        def cancel_execution(self, value):
            calls.append(value)
            raise RuntimeError("provider unavailable")

    class DeadLettersDown:
        def quarantine(self, *_):
            raise ConnectionError("the bus went away")

    def consumer(**options):
        return CancellationConsumer(
            "finance-agent-a", "xogta", "finance", bus, codec, Handler(),
            retry_coordinator=ConsumerRetryCoordinator(store, ConsumerRetrySettings(max_attempts=1)), **options)

    topic, group = TopicNames.control("xogta", "finance"), "artio-orchestra-agent-finance-agent-a-control"
    source = bus.publish(topic, "finance", codec.encode(command()))
    with pytest.raises(ConnectionError):  # attempts used up, and then it could not be quarantined
        consumer(dead_letter_publisher=DeadLettersDown()).process_once()
    assert store.purge_completed(FAR) == 0
    assert store.get(source, group).status == "EXHAUSTED"

    with psycopg.connect(postgres_dsn) as connection:
        connection.execute("UPDATE artio_orchestra_bus_leases SET lease_expires_at = now()")
    assert consumer().process_once() is None
    assert len(calls) == 1  # quarantined on redelivery, not tried again
    assert bus.lag(topic, group) == 0
    assert store.get(source, group).status == "COMPLETED"
    assert store.purge_completed(FAR) == 1


def test_a_message_still_being_retried_keeps_its_count(postgres_dsn) -> None:
    store, bus = PostgresConsumerRetryStore(postgres_dsn), _bus(postgres_dsn)
    record = bus.publish("t", "p", b"poison")
    store.record_failure(record, "g", RuntimeError("no"), OLD, ConsumerRetrySettings())
    assert store.purge_completed(FAR) == 0
    assert store.get(record, "g").attempt_count == 1
