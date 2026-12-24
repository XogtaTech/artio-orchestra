"""A job that cannot be started ends its run FAILED, and the Agent goes on."""

import errno
import json
import os
import subprocess
import sys
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import pytest

from artio_orchestra_agent import DriverRegistry, ManagedServiceDriver, OutcomeReporter, WorkConsumer
from artio_orchestra_agent.drivers import InterruptibleLocalCommandDriver
from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_core import (
    ContractCodec,
    ExecutionMode,
    OutcomeStatus,
    RuntimeType,
    TriggerContext,
    TriggerType,
)
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_kafka.postgres_bus import PostgresBus
from artio_orchestra_master import run_evidence
from tests.integration.test_local_orchestration import work_request
from tests.secret_files import secret_file

ROOT = Path(__file__).resolve().parents[2]
TOPIC = TopicNames.work("xogta", "finance")
NOW = datetime(2026, 12, 24, 12, 0, tzinfo=timezone.utc)


def _work(attributes=b"", trigger=None, **launch):
    work = work_request()
    launch = {"runtime_identity_ref": "irsa:finance-runner", "command": [sys.executable, "-c", "pass"], **launch}
    work = replace(
        work, launch_spec=replace(work.launch_spec, **launch),
        envelope=replace(work.envelope, target="finance-agent-a", extra_attributes=attributes))
    if trigger is not None:
        work = replace(work, trigger_context=TriggerContext(
            trigger_type=TriggerType.FILE_WATCH, triggered_at=NOW, scheduled_for=NOW, details=trigger))
    return work


def _governance(value):
    return json.dumps({"artio_orchestra_governance": value}).encode()


UNSTARTABLE = {
    "no such program": ({"command": ["/no/such/program"]}, "No such file"),
    "not a program": ({"command": [str(ROOT / "README.md")]}, "denied"),
    "nothing to run": ({"command": [], "entrypoint": None}, "requires command or entrypoint"),
    "a NUL in an argument": ({"command": [sys.executable, "a\0b"]}, "null byte"),
    "governance that is no object": ({"attributes": _governance("yes")}, "must be a JSON object"),
    "governance without its fields": ({"attributes": _governance({"producer": "etl"})}, "requires"),
    "no driver for the runtime": ({
        "runtime_type": RuntimeType.DATABRICKS, "execution_mode": ExecutionMode.REMOTE,
        "target_ref": {"job": "1"}}, "no driver registered"),
    "no identity": ({"runtime_identity_ref": ""}, "runtime_identity_ref"),
    "a watch for an unknown event": ({
        "trigger": {"watch_path": str(ROOT), "file_pattern": "*", "event": "sneeze"}}, "sneeze"),
}


def _agent(bus, dsn, drivers=None, codec=None):
    return WorkConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec or ContractCodec(ROOT),
        None if drivers else InterruptibleLocalCommandDriver(),
        OutcomeReporter("finance-agent-a", bus, codec or ContractCodec(ROOT), tenant_id="xogta"),
        driver_registry=drivers, execution_store=PostgresExecutionStore(dsn))


def _finals(bus, codec):
    finals = {}
    while (record := bus.poll(TopicNames.outcomes("xogta"), "test")) is not None:
        bus.acknowledge(record, "test")
        outcome = codec.decode_outcome(record.value)
        if outcome.status is not OutcomeStatus.RUNNING:
            finals.setdefault(outcome.envelope.correlation_id, []).append(outcome)
    return finals


def test_a_real_agent_fails_the_runs_it_cannot_start_and_keeps_its_other_jobs(postgres_dsn) -> None:
    codec, bus = ContractCodec(ROOT), PostgresBus(postgres_dsn, idle_pause_seconds=0.0, agent_journal=True)
    works = {name: _work(**arguments) for name, (arguments, _) in UNSTARTABLE.items()}
    works["good"] = _work()
    for work in works.values():
        bus.publish(TOPIC, "finance", codec.encode(work))
    environment = {
        **{name: value for name, value in os.environ.items() if not name.startswith("ARTIO_")},
        "ARTIO_ORCHESTRA_TENANT_ID": "xogta", "ARTIO_ORCHESTRA_PROJECT_ID": "finance",
        "ARTIO_ORCHESTRA_AGENT_ID": "finance-agent-a", "ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF": "finance-child",
        "ARTIO_ORCHESTRA_TRANSPORT": "postgres", "ARTIO_ORCHESTRA_BUS_DATABASE_FILE": secret_file(postgres_dsn),
        "ARTIO_ORCHESTRA_REPOSITORY_ROOT": str(ROOT),
    }
    agent = subprocess.Popen(
        [sys.executable, "-m", "artio_orchestra_agent"], env=environment, cwd=ROOT,
        stdout=subprocess.DEVNULL, stderr=subprocess.PIPE, text=True)
    try:
        finals, deadline = {}, time.monotonic() + 60
        while len(finals) < len(works) and agent.poll() is None and time.monotonic() < deadline:
            finals.update(_finals(bus, codec))
            time.sleep(0.1)
        assert agent.poll() is None, agent.stderr.read()[-2000:]
    finally:
        agent.kill()
        agent.communicate()
    for name, (_, reason) in UNSTARTABLE.items():
        (final,) = finals[works[name].envelope.message_id]
        assert final.status is OutcomeStatus.FAILED, name
        assert reason in final.error, name
        assert not run_evidence.may_have_committed(final), name  # so it is retried as configured
    assert finals[works["good"].envelope.message_id][0].status is OutcomeStatus.SUCCESS
    assert bus.lag(TOPIC, "artio-orchestra-agent-finance-agent-a") == 0
    with psycopg.connect(postgres_dsn) as connection:
        assert connection.execute(
            "SELECT count(*) FROM agent_executions WHERE status <> 'COMPLETED'").fetchone()[0] == 0
        assert connection.execute(
            "SELECT count(*) FROM artio_orchestra_bus_messages WHERE topic LIKE '%dead%'").fetchone()[0] == 0


def test_a_governed_run_says_whether_an_earlier_agent_may_have_started_it(postgres_dsn) -> None:
    codec, bus = ContractCodec(ROOT), InMemoryBus()
    fresh, taken = (_work(attributes=_governance("yes")) for _ in range(2))
    PostgresExecutionStore(postgres_dsn).start(
        taken.envelope.message_id, taken.schedule_instance_id, RuntimeType.PYTHON, NOW)
    for work in (fresh, taken):
        bus.publish(TOPIC, "finance", codec.encode(work))
    agent = _agent(bus, postgres_dsn)
    outcomes = [agent.process_once() for _ in range(2)]
    assert [outcome.status for outcome in outcomes] == [OutcomeStatus.FAILED] * 2
    assert [run_evidence.may_have_committed(outcome) for outcome in outcomes] == [False, True]
    assert run_evidence.run_state(outcomes[0])["evidence_error"].endswith("must be a JSON object")


def test_a_remote_run_under_way_is_not_failed_by_an_agent_without_its_driver(postgres_dsn) -> None:
    codec, bus = ContractCodec(ROOT), InMemoryBus()
    work = _work(runtime_type=RuntimeType.DATABRICKS, execution_mode=ExecutionMode.REMOTE, target_ref={"job": "1"})
    store = PostgresExecutionStore(postgres_dsn)
    store.start(work.envelope.message_id, work.schedule_instance_id, RuntimeType.DATABRICKS, NOW)
    store.attach_remote_handle(work.envelope.message_id, RuntimeType.DATABRICKS, "run-42")
    bus.publish(TOPIC, "finance", codec.encode(work))
    with pytest.raises(ValueError, match="no driver registered"):
        _agent(bus, postgres_dsn).process_once()
    assert not _finals(bus, codec)


@pytest.mark.parametrize("error,fails", (
    (ValueError("target_ref requires function_name"), True),
    (json.JSONDecodeError("a proxy's answer", "", 0), False),  # after the call was made
    (ConnectionError("the service cannot be reached"), False),
))
def test_a_remote_job_fails_for_its_own_target_and_not_for_a_service_fault(postgres_dsn, error, fails) -> None:
    class Client:
        def submit(self, *_, **__):
            raise error

    codec, bus, drivers = ContractCodec(ROOT), InMemoryBus(), DriverRegistry()
    remote = ManagedServiceDriver({RuntimeType.LAMBDA: Client()}, PostgresExecutionStore(postgres_dsn))
    drivers.register(remote.runtime_types, remote)
    bus.publish(TOPIC, "finance", codec.encode(_work(
        runtime_type=RuntimeType.LAMBDA, execution_mode=ExecutionMode.REMOTE, target_ref={"a": "b"})))
    agent = _agent(bus, postgres_dsn, drivers)
    if fails:
        assert "requires function_name" in agent.process_once().error
    else:
        with pytest.raises(type(error)):
            agent.process_once()
        assert not _finals(bus, codec)


def test_the_agents_own_faults_do_not_fail_a_run(postgres_dsn, monkeypatch) -> None:
    codec, bus = ContractCodec(ROOT), InMemoryBus()
    bus.publish(TOPIC, "finance", codec.encode(_work()))

    def no_processes_left(*_, **__):
        raise OSError(errno.EAGAIN, "Resource temporarily unavailable")

    with monkeypatch.context() as patched:
        patched.setattr("artio_orchestra_agent.drivers.subprocess.Popen", no_processes_left)
        with pytest.raises(BlockingIOError):
            _agent(bus, postgres_dsn).process_once()
    agent = _agent(bus, postgres_dsn)

    def database_gone(*_, **__):
        raise psycopg.OperationalError("the connection is closed")

    monkeypatch.setattr(agent._execution_store, "find", database_gone)
    with pytest.raises(psycopg.OperationalError):
        agent.process_once()
    assert not _finals(bus, codec)
    # The dispatch is still there, and a healthy Agent runs it.
    healthy, deadline = _agent(bus, postgres_dsn), time.monotonic() + 20
    outcome = None
    while outcome is None and time.monotonic() < deadline:
        outcome = healthy.process_once()
    assert outcome.status is OutcomeStatus.SUCCESS
