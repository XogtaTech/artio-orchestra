"""Whose job a dispatch is that another Agent process had, and what becomes of it."""

import json

import subprocess
import sys
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from artio_orchestra_agent import ManagedServiceDriver, PostgresExecutionStore, RemoteStatus
from artio_orchestra_agent.app import AgentApplication, AgentSettings
from artio_orchestra_agent.drivers import InterruptibleLocalCommandDriver, JobNotStarted
from artio_orchestra_agent.execution_lease import ExecutionLease
from artio_orchestra_agent.execution_store import HELD, JobJournal
from artio_orchestra_agent.generic_dag import GenericDagInterpreter
from artio_orchestra_agent.governance import GovernanceHandoffManager, is_repeatable
from artio_orchestra_agent.local_process import JobProcess, end_groups, group_exists
from artio_orchestra_agent.local_triggers import LocalConditionEvaluator, WatchExpired
from artio_orchestra_core import CancelExecution, OutcomeStatus, RuntimeType
from artio_orchestra_identity.cloud_exchange import ExchangeError
from artio_orchestra_kafka import InMemoryBus, TopicNames
from tests.unit.test_agent_app import environment
from tests.unit.test_committed_pending import CODEC, spool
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
    watching,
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
    consumer = agent(bus, InterruptibleLocalCommandDriver(), store, ExecutionLease(postgres_dsn, 1.0))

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
    store.set_local_job(request.envelope.message_id, "", elsewhere)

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


@pytest.mark.parametrize(("asked", "away", "reported"), (
    (True, 500, True),  # the database is back before the limit of 600 seconds
    (True, 700, False),
    (False, 500, True),
    (False, 700, False),
))
def test_a_result_that_cannot_be_stored_is_tried_for_as_long_as_the_limit(
    tmp_path, postgres_dsn, monkeypatch, asked, away, reported
) -> None:
    """Here a round of the loop takes ten seconds."""
    bus, store, clock = InMemoryBus(), PostgresExecutionStore(postgres_dsn), [0.0]
    bus.close = lambda: None
    request = governed(code="import time; time.sleep(1)")
    publish(bus, request)
    consumer = agent(bus, InterruptibleLocalCommandDriver(), store)
    assert consumer.process_once() is None
    consumer._drivers.resolve(RuntimeType.PYTHON)._processes[request.envelope.message_id].process.wait()
    finish = store.finish

    def away_for_a_while(*arguments):
        clock[0] += 10
        if clock[0] < away:
            raise psycopg.OperationalError("password authentication failed")  # no outage: it ends
        return finish(*arguments)

    monkeypatch.setattr(store, "finish", away_for_a_while)
    monkeypatch.setattr("artio_orchestra_agent.app.time.sleep", lambda _: None)
    application = AgentApplication(
        AgentSettings.from_environment(environment()), bus=bus, consumer=consumer, ready_file=tmp_path / "ready",
        monotonic_clock=lambda: clock[0])
    if asked:
        application.stop()
        application.run()
    else:
        with pytest.raises(psycopg.OperationalError):
            application.run()

    assert bool(finals(bus)) is reported
    assert (consumer.unreported() == []) is reported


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
    runs = agent(bus, InterruptibleLocalCommandDriver(governance=GovernanceHandoffManager(spool(tmp_path))), store,
                 ExecutionLease(postgres_dsn) if known else None)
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
    assert "may have committed rows: look in the destination" in outcome.error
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
    assert outcome.error.startswith(
        "wrong day; the service did not cancel it (LookupError): it may still be running there; ")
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
    assert outcome.error.startswith("wrong day; it is not known whether it still runs; ")


# ── two replicas and one job ───────────────────────────────────────────────


class ManyInHand(SingleDeliveryBus):
    """Delivers each record once, the next one also while others are in hand,
    as Kafka and PostgreSQL do."""

    def __init__(self) -> None:
        super().__init__()
        self.work = []

    def publish(self, topic, key, value):
        record = super().publish(topic, key, value)
        if topic == TopicNames.work("xogta", "finance"):
            self.work.append(record)
        return record

    def poll(self, topic, consumer_group):
        if topic != TopicNames.work("xogta", "finance"):
            return super().poll(topic, consumer_group)
        return self.work.pop(0) if self.work else None

    def acknowledge(self, record, consumer_group) -> None:
        if record.topic != TopicNames.work("xogta", "finance"):
            super().acknowledge(record, consumer_group)


class Counted:
    """One dispatch, given to two replicas each on a bus of its own."""

    def __init__(self, directory, dsn, seconds: float = 60, before=(), **request) -> None:
        self.ran, self.dsn, self.seconds = directory / "ran", dsn, seconds
        self.request = governed(code="import time; open({!r}, 'a').write('x'); time.sleep(20)".format(
            str(self.ran)), **request)
        self.buses, self.drivers = (ManyInHand(), ManyInHand()), []
        for work in before:
            publish(self.buses[0], work)
        for bus in self.buses:
            publish(bus, self.request)

    def replica(self, number: int, identities=None):
        self.drivers.append(InterruptibleLocalCommandDriver())
        lease = ExecutionLease(self.dsn, self.seconds)
        return agent(self.buses[number], self.drivers[-1], PostgresExecutionStore(self.dsn), lease, identities), lease

    def runs(self) -> int:
        """How many have it running, once each had time to start it."""
        time.sleep(0.5)
        assert len(self.ran.read_text()) == 1
        return sum(self.request.envelope.message_id in driver.running() for driver in self.drivers)

    def close(self) -> None:
        for driver in self.drivers:
            driver.interrupt("the test is over")


@pytest.fixture
def counted(tmp_path, postgres_dsn):
    made = []

    def make(*arguments, **keywords):
        made.append(Counted(tmp_path, postgres_dsn, *arguments, **keywords))
        return made[-1]

    yield make
    for each in made:
        each.close()


def test_two_replicas_that_take_a_dispatch_at_the_same_moment_start_it_once(counted, monkeypatch) -> None:
    """Both read the journal before either has written to it."""
    job = counted()
    (first, _), (second, _) = job.replica(0), job.replica(1)
    start = first._execution_store.start

    def after_the_other(*arguments, **keywords):
        second.process_once()
        return start(*arguments, **keywords)

    monkeypatch.setattr(first._execution_store, "start", after_the_other)
    first.process_once()
    for _ in range(3):
        first.process_once()
        second.process_once()

    assert job.runs() == 1
    assert list(first._waiting) == [job.request.envelope.message_id]
    assert first._local_resources._in_use.get("spot", 0) == 0


def test_a_replica_whose_job_was_taken_over_while_it_waited_does_not_start_it(counted) -> None:
    """The last thing before the job starts is to ask whose it is."""
    job = counted(seconds=1, before=[governed(code="import time; time.sleep(1.5)")])
    paused, _ = job.replica(0)
    paused.process_once()
    paused.process_once()
    message_id = job.request.envelope.message_id
    assert paused._execution_store.get(message_id).local_job == HELD
    time.sleep(1.1)  # its lease runs out
    other, lease = job.replica(1)
    lease.start()
    until = time.monotonic() + 10
    while not job.drivers[1].running() and time.monotonic() < until:
        other.process_once()

    until = time.monotonic() + 2  # its first job ends; it would be this one's turn
    while time.monotonic() < until:
        paused.process_once()

    assert job.runs() == 1
    assert job.drivers[0].running() == [] and message_id in paused._waiting
    lease.close()


def test_a_job_that_another_replica_has_by_now_is_ended_here(counted) -> None:
    job = counted()
    consumer, _ = job.replica(0)
    consumer.process_once()
    assert job.runs() == 1
    with psycopg.connect(job.dsn, autocommit=True) as connection:
        connection.execute("UPDATE agent_executions SET owner = 'another'")
    consumer._look_again = 0.0

    consumer.process_once()

    assert job.drivers[0].running() == []
    assert finals(job.buses[0]) == []
    assert job.request.envelope.message_id in consumer._waiting


def test_a_dispatch_let_go_is_released_by_its_file_once_more(tmp_path) -> None:
    """The other replica went away before it had started the job."""
    (tmp_path / "day.csv").write_text("1")
    conditions, plan = LocalConditionEvaluator(), GenericDagInterpreter().interpret(watching(tmp_path, governed()))

    assert conditions.ready(plan, NOW) and conditions.ready(plan, NOW)
    assert conditions.released_files(plan) == (str(tmp_path / "day.csv"),)


@pytest.mark.parametrize("known", ("before", "at the start", "at the launch"))
def test_the_next_dispatch_of_a_watched_job_is_not_skipped_for_one_that_runs_elsewhere(
    tmp_path, postgres_dsn, monkeypatch, known
) -> None:
    """Nobody else would watch for its file."""
    (tmp_path / "day1.csv").write_text("1")
    bus, store = ManyInHand(), PostgresExecutionStore(postgres_dsn)
    current, following = watching(tmp_path, governed()), watching(tmp_path, governed())
    publish(bus, current)
    message_id = current.envelope.message_id

    def another_takes_it():
        store.start(message_id, "run-1", RuntimeType.PYTHON, NOW, owner="another", lease_seconds=60)

    consumer = agent(bus, InterruptibleLocalCommandDriver(), store, ExecutionLease(postgres_dsn))
    start = store.start
    if known == "before":
        another_takes_it()
    elif known == "at the start":
        monkeypatch.setattr(store, "start", lambda *a, **k: (
            start(message_id, "run-1", RuntimeType.PYTHON, NOW, owner="another", lease_seconds=60), start(*a, **k))[1])
    else:
        monkeypatch.setattr(JobJournal, "job_starts", lambda self, _: False)
    assert consumer.process_once() is None
    monkeypatch.undo()
    if known == "at the launch":
        with psycopg.connect(postgres_dsn, autocommit=True) as connection:
            connection.execute(
                "UPDATE agent_executions SET owner = 'another', lease_expires_at = now() + interval '60 seconds'")
    (tmp_path / "day1.csv").unlink()

    publish(bus, following)
    for _ in range(3):
        assert consumer.process_once() is None

    assert set(consumer._waiting) == {message_id, following.envelope.message_id}
    (tmp_path / "day2.csv").write_text("2")
    assert to_its_end(consumer).envelope.correlation_id == following.envelope.message_id


def test_a_job_that_was_taken_over_as_it_started_is_ended_at_once(counted, monkeypatch) -> None:
    job = counted()
    consumer, _ = job.replica(0)
    spawn, started = job.drivers[0]._spawn, []

    def taken_over_meanwhile(*arguments):
        with psycopg.connect(job.dsn, autocommit=True) as connection:
            connection.execute("UPDATE agent_executions SET owner = 'another'")
        started.append(spawn(*arguments))
        return started[-1]

    monkeypatch.setattr(job.drivers[0], "_spawn", taken_over_meanwhile)
    assert consumer.process_once() is None

    assert not group_exists(started[0].pid)
    assert job.drivers[0].running() == [] and job.drivers[0]._cancelled == set()
    assert job.request.envelope.message_id in consumer._waiting


@pytest.mark.parametrize("error", (
    ConnectionError("the token service does not answer"), ExchangeError("AWS STS is unreachable", unavailable=True),
    ExchangeError("AWS STS returned HTTP 503", status=503),
))
def test_a_run_whose_identity_cannot_be_had_now_waits_and_the_others_go_on(counted, monkeypatch, error) -> None:
    class Identities:
        away = True

        def open(self, plan):
            if self.away and plan.message_id == job.request.envelope.message_id:
                raise error

    job, identities = counted(), Identities()
    consumer, _ = job.replica(0, identities)
    assert consumer.process_once() is None
    row = consumer._execution_store.get(job.request.envelope.message_id)
    assert (row.owner, row.local_job) == ("", HELD)

    other = governed(code="pass")
    publish(job.buses[0], other)
    assert to_its_end(consumer).envelope.correlation_id == other.envelope.message_id
    assert consumer.process_once() is None and not job.ran.exists()

    identities.away = False
    monkeypatch.setattr("artio_orchestra_agent.consumer.monotonic", lambda: time.monotonic() + 16)
    consumer.process_once()
    assert job.runs() == 1


def test_a_run_whose_identity_cannot_be_had_for_an_hour_fails_and_may_be_sent_again(counted, monkeypatch) -> None:
    class Away:
        def open(self, plan):
            raise ExchangeError("AWS STS is unreachable", unavailable=True)

    job, ahead = counted(), [0]
    consumer, _ = job.replica(0, Away())
    monkeypatch.setattr("artio_orchestra_agent.consumer.monotonic", lambda: time.monotonic() + ahead[0])
    assert consumer.process_once() is None
    ahead[0] = 3601

    outcome = consumer.process_once()

    assert "AWS STS is unreachable" in outcome.error
    assert state_of(outcome)["rows_must_not_be_resent"] is False


def test_an_identity_that_is_refused_fails_its_run_and_not_the_agent(counted) -> None:
    class Denied:
        def open(self, plan):
            raise ExchangeError("AWS STS: AccessDenied", "AccessDenied", denied=True, status=403)

    job = counted()
    consumer, _ = job.replica(0, Denied())

    outcome = consumer.process_once()

    assert outcome.status is OutcomeStatus.FAILED and "AccessDenied" in outcome.error
    assert state_of(outcome)["rows_must_not_be_resent"] is False


def test_the_time_nobody_looked_counts_for_no_watch(tmp_path) -> None:
    conditions = LocalConditionEvaluator()
    plan = GenericDagInterpreter().interpret(watching(tmp_path, governed()))  # a limit of one second
    assert conditions.ready(plan, NOW) is False
    conditions.paused(60)

    assert conditions.ready(plan, NOW + timedelta(seconds=60.9)) is False
    with pytest.raises(WatchExpired):
        conditions.ready(plan, NOW + timedelta(seconds=61.1))
    (tmp_path / "day.csv").write_text("1")
    assert conditions.ready(plan, NOW + timedelta(seconds=99)) is True  # it is there, however late it is seen


# ── a job that an earlier process left behind ──────────────────────────────


def left_behind(dsn, request, at: float) -> tuple:
    process = subprocess.Popen(["sleep", "60"], start_new_session=True)
    store, message_id = PostgresExecutionStore(dsn), request.envelope.message_id
    store.start(message_id, request.schedule_instance_id, RuntimeType.PYTHON, NOW, owner="gone", lease_seconds=-1)
    store.set_local_job(message_id, "gone", replace(JobProcess.of(process.pid), at=at).to_text())
    return process, store


def test_a_person_can_cancel_a_job_that_was_left_behind_and_hangs(postgres_dsn) -> None:
    bus, request = SingleDeliveryBus(), governed()
    publish(bus, request)
    process, store = left_behind(postgres_dsn, request, time.time())
    consumer = agent(bus, InterruptibleLocalCommandDriver(), store, ExecutionLease(postgres_dsn, 1.0))
    until = time.monotonic() + 1
    while time.monotonic() < until:
        assert consumer.process_once() is None  # waits for it
    assert store.get(request.envelope.message_id).owner == consumer._owner

    outcome = consumer.cancel_execution(cancellation(request))

    assert outcome.status is OutcomeStatus.CANCELLED and "it no longer runs" in outcome.error
    assert process.wait(timeout=1) != 0
    assert finals(bus) == [outcome] and consumer._waiting == {}


@pytest.mark.parametrize("why", ("time limit", "cancellation"))
def test_the_process_that_waits_for_a_job_left_behind_ends_it(postgres_dsn, why) -> None:
    bus, request = SingleDeliveryBus(), governed()
    publish(bus, request)
    process, store = left_behind(postgres_dsn, request, time.time() - (request.timeout_seconds if why == "time limit" else 0))
    if why == "cancellation":  # left for the one before, which then ended
        store.request_cancellation(request.envelope.message_id, CODEC.encode(cancellation(request)))

    outcome = to_its_end(agent(bus, InterruptibleLocalCommandDriver(), store, ExecutionLease(postgres_dsn, 1.0)))

    assert process.wait(timeout=1) != 0
    assert outcome.status is (OutcomeStatus.FAILED if why == "time limit" else OutcomeStatus.CANCELLED)
    assert "no longer runs" in outcome.error


# ── the end of a job here ──────────────────────────────────────────────────


def test_a_job_that_had_ended_when_it_is_cancelled_reports_how(postgres_dsn) -> None:
    bus, request = SingleDeliveryBus(), governed(code="pass")
    publish(bus, request)
    driver = InterruptibleLocalCommandDriver()
    consumer = agent(bus, driver, PostgresExecutionStore(postgres_dsn))
    assert consumer.process_once() is None
    driver._processes[request.envelope.message_id].process.wait()

    outcome = consumer.cancel_execution(cancellation(request))

    assert outcome.exit_code == 0 and outcome.status is OutcomeStatus.COMMITTED_PENDING
    assert finals(bus) == [outcome]


def test_a_job_that_loads_in_the_background_is_not_over_before_that_is(tmp_path, monkeypatch) -> None:
    """Its first process has ended with 0; the loader has not, however long
    it takes: here a second counts as an hour."""
    monkeypatch.setattr("artio_orchestra_agent.drivers.monotonic", lambda: time.monotonic() * 3600)
    rows = tmp_path / "rows"
    loader = "import time\nfor _ in range(8):\n    open({!r}, 'a').write('x'); time.sleep(0.2)".format(str(rows))
    bus = SingleDeliveryBus()
    publish(bus, replace(governed(
        code="import subprocess, sys; subprocess.Popen([sys.executable, '-c', {!r}])".format(loader)), timeout_seconds=None))

    outcome = to_its_end(agent(bus, InterruptibleLocalCommandDriver()))

    assert outcome.exit_code == 0
    assert rows.read_text() == "x" * 8


@pytest.mark.parametrize("how", ("time limit", "cancellation"))
def test_a_loader_in_the_background_ends_with_its_job(postgres_dsn, how) -> None:
    bus = SingleDeliveryBus()
    request = governed(code="import subprocess; subprocess.Popen(['sleep', '60'])")
    request = replace(request, timeout_seconds=1 if how == "time limit" else None)
    publish(bus, request)
    driver = InterruptibleLocalCommandDriver()
    consumer = agent(bus, driver, PostgresExecutionStore(postgres_dsn))
    assert consumer.process_once() is None
    process = driver._processes[request.envelope.message_id].process
    process.wait()

    outcome = to_its_end(consumer) if how == "time limit" else consumer.cancel_execution(cancellation(request))

    assert outcome.status is (OutcomeStatus.FAILED if how == "time limit" else OutcomeStatus.CANCELLED)
    assert not group_exists(process.pid)


# ── a service that would run it again ──────────────────────────────────────


@pytest.mark.parametrize(("runtime", "again"), ((RuntimeType.LAMBDA, False), (RuntimeType.DATABRICKS, True)))
def test_a_submission_nobody_knows_the_answer_to_is_repeated_only_where_it_is_recognised(
    postgres_dsn, runtime, again
) -> None:
    class Service:
        submitted = []

        def submit(self, *arguments, **keywords):
            self.submitted.append(keywords["request_id"])
            return "h-1"

        def poll_status(self, handle):
            return RemoteStatus.RUNNING

    bus, request = InMemoryBus(), governed(**{**REMOTE, "runtime_type": runtime})
    publish(bus, request)
    store = PostgresExecutionStore(postgres_dsn)
    store.start(request.envelope.message_id, "run-1", runtime, NOW)

    outcome = agent(bus, ManagedServiceDriver({runtime: Service()}, execution_store=store), store).process_once()

    assert bool(Service.submitted) is again
    if not again:
        assert state_of(outcome)["rows_must_not_be_resent"] is True
