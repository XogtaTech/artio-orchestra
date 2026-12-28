"""Whose job a dispatch is that another Agent process had, and what becomes of it."""

import json

import subprocess
import sys
import time
from dataclasses import replace
from datetime import datetime, timezone

import psycopg
import pytest

from artio_orchestra_agent import ManagedServiceDriver, PostgresExecutionStore
from artio_orchestra_agent.app import AgentApplication, AgentSettings
from artio_orchestra_agent.drivers import InterruptibleLocalCommandDriver, JobNotStarted
from artio_orchestra_agent.execution_lease import ExecutionLease
from artio_orchestra_agent.execution_store import HELD
from artio_orchestra_agent.generic_dag import GenericDagInterpreter
from artio_orchestra_agent.governance import GovernanceHandoffManager, is_repeatable
from artio_orchestra_agent.local_process import JobProcess, end_groups, group_exists
from artio_orchestra_core import CancelExecution, OutcomeStatus, RuntimeType
from artio_orchestra_kafka import InMemoryBus
from tests.unit.test_agent_app import environment
from tests.unit.test_committed_pending import spool
from tests.unit.test_outcome_is_kept_until_published import finals
from tests.unit.test_resumable_delivery import SingleDeliveryBus
from tests.unit.test_rows_that_may_have_committed import (
    REMOTE,
    FailsByItself,
    agent,
    governed,
    publish,
    state_of,
    to_its_end,
)

NOW = datetime(2026, 12, 27, 12, 0, tzinfo=timezone.utc)


# ── a process, and the number it had ───────────────────────────────────────


def sleeper(code: str = "import time; time.sleep(60)") -> subprocess.Popen:
    return subprocess.Popen([sys.executable, "-c", code], start_new_session=True, stdout=subprocess.PIPE)


def test_a_job_is_recognised_by_more_than_its_number() -> None:
    process = sleeper()
    try:
        kept = JobProcess.from_text(JobProcess.of(process.pid).to_text())
        assert kept.runs() is True
        assert replace(kept, started="another time").runs() is False
        assert replace(kept, host="another-host").runs() is None
        assert replace(kept, space="another boot").runs() is None
    finally:
        assert end_groups([process]) == []
    assert kept.runs() is False


@pytest.mark.parametrize("text", (None, "", HELD, "[1]", '{"pid": 1}'))
def test_a_journal_that_names_no_process(text) -> None:
    assert JobProcess.from_text(text) is None


def test_a_job_is_gone_only_with_all_that_it_started() -> None:
    """The first process ends at the signal, its child does not."""
    process = sleeper(
        "import signal, subprocess, sys, time\n"
        "child = subprocess.Popen([sys.executable, '-c', 'import signal, time; "
        "signal.signal(signal.SIGTERM, signal.SIG_IGN); print(1, flush=True); time.sleep(60)'])\n"
        "time.sleep(60)")
    assert process.stdout.readline() == b"1\n"

    assert end_groups([process], grace_seconds=0.3) == []

    assert not group_exists(process.pid)


# ── the lease ──────────────────────────────────────────────────────────────


def test_an_execution_is_taken_over_only_once_its_holder_is_silent(postgres_dsn) -> None:
    store = PostgresExecutionStore(postgres_dsn)
    store.start("m-1", "run-1", RuntimeType.PYTHON, NOW, held=True, owner="a", lease_seconds=60)
    assert (store.get("m-1").lease_over, store.get("m-1").may_have_started) == (False, False)
    assert store.claim("m-1", "b", 60) is False
    with psycopg.connect(postgres_dsn, autocommit=True) as connection:
        connection.execute("UPDATE agent_executions SET lease_expires_at = now() - interval '1 second'")

    assert store.get("m-1").lease_over
    assert store.claim("m-1", "b", 60) is True
    assert store.claim("m-1", "a", 60) is False


def test_a_lease_is_renewed_while_the_process_lives_and_let_go_at_its_end(postgres_dsn) -> None:
    store, lease = PostgresExecutionStore(postgres_dsn), ExecutionLease(postgres_dsn, 1.0).start()
    store.start("m-1", "run-1", RuntimeType.PYTHON, NOW, owner=lease.owner, lease_seconds=lease.seconds)
    until = time.monotonic() + 2.5
    while time.monotonic() < until:
        assert not store.get("m-1").lease_over
        time.sleep(0.1)

    lease.close()

    assert store.get("m-1").owner == ""


def test_a_process_waits_before_it_takes_a_lease_that_ran_out(postgres_dsn) -> None:
    """The holder may live, and only have been cut off from the database."""
    bus, request, store = InMemoryBus(), governed(), PostgresExecutionStore(postgres_dsn)
    publish(bus, request)
    store.start(request.envelope.message_id, "run-1", RuntimeType.PYTHON, NOW, owner="other", lease_seconds=-1)
    consumer = agent(bus, InterruptibleLocalCommandDriver(), store)
    consumer._lease = ExecutionLease(postgres_dsn, 1.0)

    assert consumer.process_once() is None
    assert store.get(request.envelope.message_id).owner == "other"

    outcome = to_its_end(consumer)
    assert state_of(outcome)["rows_must_not_be_resent"] is True
    assert "not known whether it still runs" in outcome.error


# ── what was never started, and what was lost ──────────────────────────────


def test_a_run_whose_start_could_not_be_reported_was_never_started(tmp_path, postgres_dsn, monkeypatch) -> None:
    bus = InMemoryBus()
    publish(bus, governed())
    first = agent(bus, InterruptibleLocalCommandDriver(), PostgresExecutionStore(postgres_dsn))
    monkeypatch.setattr(first._reporter, "progress", lambda *_: (_ for _ in ()).throw(ConnectionError("the bus")))
    with pytest.raises(ConnectionError):
        first.process_once()

    outcome = to_its_end(agent(bus, FailsByItself(tmp_path, second=JobNotStarted("no such program")),
                               PostgresExecutionStore(postgres_dsn)))

    assert state_of(outcome)["rows_must_not_be_resent"] is False


def test_a_program_that_could_not_be_started_is_journalled_as_such(postgres_dsn, monkeypatch) -> None:
    bus, request, store = InMemoryBus(), governed(), PostgresExecutionStore(postgres_dsn)
    publish(bus, request)
    driver = InterruptibleLocalCommandDriver()

    def no_processes(*_):
        assert store.get(request.envelope.message_id).local_job is None  # from here on it may have run
        raise OSError(11, "Resource temporarily unavailable")

    monkeypatch.setattr(driver, "_spawn", no_processes)
    with pytest.raises(OSError):
        agent(bus, driver, store).process_once()

    assert store.get(request.envelope.message_id).local_job == HELD


def test_a_lost_run_says_what_it_was_to_run_with(postgres_dsn) -> None:
    bus, request, store = InMemoryBus(), governed(), PostgresExecutionStore(postgres_dsn)
    request = replace(request, trigger_context=replace(
        request.trigger_context, details={"param.business_date": "2026-12-26", "schedule": "nightly"}))
    publish(bus, request)
    elsewhere = JobProcess(4711, "1", "host-b", "").to_text()
    store.start(request.envelope.message_id, "run-1", RuntimeType.PYTHON, NOW)
    store.job_started(request.envelope.message_id, elsewhere)

    outcome = to_its_end(agent(bus, InterruptibleLocalCommandDriver(), store))

    assert outcome.outputs == {"param.business_date": "2026-12-26"}
    assert "may still be running, as process 4711 on host-b" in outcome.error
    assert [final.status for final in finals(bus)] == [OutcomeStatus.FAILED]


# ── the declaration ────────────────────────────────────────────────────────


@pytest.mark.parametrize(("declared", "repeatable"), ((None, False), (False, False), (True, True), ("true", False)))
def test_a_job_is_repeatable_only_if_it_says_so(declared, repeatable) -> None:
    specification = {} if declared is None else {"repeatable": declared}
    assert is_repeatable(json.dumps({"artio_orchestra_governance": specification}).encode()) is repeatable


def test_a_declaration_that_is_neither_true_nor_false_is_refused(tmp_path) -> None:
    request = governed()
    document = json.loads(request.envelope.extra_attributes)
    document["artio_orchestra_governance"]["repeatable"] = "false"
    plan = GenericDagInterpreter().interpret(replace(request, envelope=replace(
        request.envelope, extra_attributes=json.dumps(document).encode())))

    with pytest.raises(ValueError, match="repeatable must be true or false"):
        GovernanceHandoffManager(spool(tmp_path)).prepare_local(plan)


# ── an Agent that stops for an error of its own ────────────────────────────


def test_an_agent_that_fails_sees_its_jobs_out_first(tmp_path, postgres_dsn) -> None:
    bus = InMemoryBus()
    bus.close = lambda: None
    publish(bus, governed(code="import time; time.sleep(1.5)", runtime_identity_ref="irsa:finance-runner"))
    consumer = agent(bus, InterruptibleLocalCommandDriver(), PostgresExecutionStore(postgres_dsn))

    class Heartbeats:
        def publish(self):
            if consumer.local_jobs():
                raise RuntimeError("the broker does not answer")

    application = AgentApplication(
        AgentSettings.from_environment({**environment(), "ARTIO_ORCHESTRA_HEARTBEAT_SECONDS": "0.1"}),
        bus=bus, consumer=consumer, heartbeat_reporter=Heartbeats(), ready_file=tmp_path / "ready")

    with pytest.raises(RuntimeError, match="broker"):
        application.run()

    [outcome] = finals(bus)
    assert outcome.exit_code == 0


@pytest.mark.parametrize("name", ("STOP_LIMIT", "EXECUTION_LEASE"))
def test_the_limits_are_checked(name) -> None:
    with pytest.raises(ValueError, match=name):
        AgentSettings.from_environment({**environment(), "ARTIO_ORCHESTRA_{}_SECONDS".format(name): "-1"})


# ── cancelled by way of another replica ────────────────────────────────────


def cancellation(request) -> CancelExecution:
    return CancelExecution(
        command_id="22222222-2222-4222-8222-222222222222", tenant_id="xogta", project_id="finance",
        job_id=request.job_id, run_id=request.schedule_instance_id, target_message_id=request.envelope.message_id,
        target_agent_id="finance-agent-a", requested_by="operator", requested_at=NOW, reason="wrong day")


@pytest.mark.parametrize("known", (True, False))
def test_a_job_cancelled_by_way_of_another_replica_is_ended_and_the_run_ends_once(tmp_path, postgres_dsn, known) -> None:
    """``known``: the journal says that the other process has the job in hand."""
    bus, request, store = SingleDeliveryBus(), governed(code="import time; time.sleep(60)"), PostgresExecutionStore(postgres_dsn)
    publish(bus, request)
    runs = agent(bus, InterruptibleLocalCommandDriver(governance=GovernanceHandoffManager(spool(tmp_path))), store)
    runs._lease = ExecutionLease(postgres_dsn) if known else None
    other = agent(bus, InterruptibleLocalCommandDriver(), PostgresExecutionStore(postgres_dsn))
    assert runs.process_once() is None
    process = JobProcess.from_text(store.get(request.envelope.message_id).local_job)

    outcome = other.cancel_execution(cancellation(request))
    if known:
        assert outcome is None and process.runs()  # not called over while it is not
        assert finals(bus) == []
        outcome = to_its_end(runs)
    assert not process.runs()
    until = time.monotonic() + 1.5
    while time.monotonic() < until:
        runs.process_once()

    assert outcome.status is OutcomeStatus.CANCELLED
    assert finals(bus) == [outcome]
    assert runs.local_jobs() == [] and runs._active_executions == {}
    assert store.get(request.envelope.message_id).status == "COMPLETED"


def test_a_run_that_was_cancelled_does_not_end_again(tmp_path, postgres_dsn) -> None:
    """Its job ended by itself just then."""
    bus, request, store = SingleDeliveryBus(), governed(), PostgresExecutionStore(postgres_dsn)
    publish(bus, request)
    consumer = agent(bus, FailsByItself(tmp_path), store)
    finish = store.finish

    def cancelled_meanwhile(message_id, outcome):
        store.complete(message_id, NOW)
        return finish(message_id, outcome)

    store.finish = cancelled_meanwhile
    assert consumer.process_once() is None

    assert finals(bus) == []
    assert consumer._active_executions == {}


def test_a_persons_cancellation_ends_a_remote_run_whatever_its_service_answers(postgres_dsn) -> None:
    class Gone:
        def submit(self, *arguments, **keywords):
            return "h-1"

        def poll_status(self, handle):
            raise LookupError("404: no such run")

        cancel = poll_status

    bus, request, store = InMemoryBus(), governed(**REMOTE), PostgresExecutionStore(postgres_dsn)
    publish(bus, request)
    consumer = agent(bus, ManagedServiceDriver({RuntimeType.DATABRICKS: Gone()}, execution_store=store), store)
    assert consumer.process_once() is None

    outcome = consumer.cancel_execution(cancellation(request))

    assert outcome.status is OutcomeStatus.CANCELLED
    assert outcome.error == "wrong day; the service did not cancel it (LookupError): it may still be running there"
    assert finals(bus) == [outcome]
    assert store.get(request.envelope.message_id).status == "COMPLETED"


def test_a_cancellation_left_for_a_process_that_then_died_is_carried_out(postgres_dsn) -> None:
    bus, request, store = InMemoryBus(), governed(), PostgresExecutionStore(postgres_dsn)
    publish(bus, request)
    message_id = request.envelope.message_id
    store.start(message_id, request.schedule_instance_id, RuntimeType.PYTHON, NOW, owner="other", lease_seconds=60)
    consumer = agent(bus, InterruptibleLocalCommandDriver(), store)
    assert consumer.cancel_execution(cancellation(request)) is None
    with psycopg.connect(postgres_dsn, autocommit=True) as connection:
        connection.execute("UPDATE agent_executions SET owner = '', lease_expires_at = NULL")

    outcome = to_its_end(consumer)

    assert outcome.status is OutcomeStatus.CANCELLED
    assert outcome.error == "wrong day; it is not known whether it still runs"
