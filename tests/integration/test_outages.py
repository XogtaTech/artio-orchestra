"""A database or a broker that goes away, and comes back.

The Agent waits for it. Whatever it was doing just then goes on where it was:
a job is started once, and reported once.
"""

import json
import threading
import time
from collections import Counter
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import psycopg
import pytest

from artio_orchestra_agent import app as agent_app
from artio_orchestra_agent import ManagedServiceDriver, PostgresExecutionStore, RemoteStatus, DriverResult
from artio_orchestra_agent.app import AgentApplication, AgentSettings
from artio_orchestra_agent.drivers import InterruptibleLocalCommandDriver
from artio_orchestra_agent.heartbeat import PAUSED_KEY, ChildHeartbeatReporter
from artio_orchestra_core import CancelExecution, ContractCodec, OutcomeStatus, RuntimeType, secretenv
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_kafka import outage
from artio_orchestra_kafka.outage import BrokerUnavailable, is_outage
from artio_orchestra_kafka.postgres_bus import PostgresBus
from artio_orchestra_kafka.postgres_schema import run_ddl
from artio_orchestra_master.heartbeats import ChildHealthStatus, PostgresHeartbeatStore
from tests.secret_files import secret_file
from tests.unit.test_rows_that_may_have_committed import (
    REMOTE,
    agent,
    governed,
    publish,
    state_of,
    watching,
)

ROOT = Path(__file__).resolve().parents[2]
CODEC = ContractCodec(ROOT)
WORK = TopicNames.work("xogta", "finance")


class Database:
    """The way to the database, which can be cut at any statement: before the
    server has it, or after it was carried out and before the answer."""

    def __init__(self, monkeypatch) -> None:
        self.away_until, self.trace, self._cut = 0.0, [], None
        database, connect = self, psycopg.connect

        class Cursor(psycopg.Cursor):
            def execute(self, query, params=None, **keywords):
                return database._execute(self, query, lambda: super(Cursor, self).execute(query, params, **keywords))

        def through_here(dsn, **keywords):
            self._answers()
            return connect(dsn, cursor_factory=Cursor, **{**keywords, "connect_timeout": 5})

        for module in ("postgres_bus", "postgres_retry"):
            monkeypatch.setattr("artio_orchestra_kafka.{}.network_connect".format(module), through_here)
        monkeypatch.setattr("artio_orchestra_agent.postgres_execution_store.network_connect", through_here)

    def _answers(self) -> None:
        if time.monotonic() < self.away_until:
            raise psycopg.OperationalError("connection refused")

    def cut_at(self, statement: str, time_it_comes: int, after: bool, seconds: float = 0.3) -> None:
        self._cut = [statement, time_it_comes, after, seconds]

    def go_away(self, seconds: float) -> None:
        self.away_until = time.monotonic() + seconds

    @property
    def was_cut(self) -> bool:
        return self._cut is None

    def _execute(self, cursor, query, run):
        text = " ".join(str(query).split())
        if text != "SELECT 1":
            self.trace.append(text)
        if time.monotonic() < self.away_until:
            cursor.connection.close()
            raise psycopg.OperationalError("server closed the connection unexpectedly")
        if self._cut is None or self._cut[0] != text:
            return run()
        self._cut[1] -= 1
        if self._cut[1] > 0:
            return run()
        _, _, after, seconds = self._cut
        self._cut = None
        if after:
            run()
        self.go_away(seconds)
        cursor.connection.close()
        raise psycopg.OperationalError("server closed the connection unexpectedly")


@pytest.fixture
def database(monkeypatch):
    monkeypatch.setattr(agent_app, "OUTAGE_RETRY_SECONDS", 0.1)
    return Database(monkeypatch)


class Running:
    """An Agent, whole, in a thread of this process."""

    def __init__(self, dsn: str, directory: Path) -> None:
        self.dsn, self.directory = dsn, directory
        self.bus = PostgresBus(dsn, connect=psycopg.connect, idle_pause_seconds=0.0, agent_journal=True)
        self.application = AgentApplication(AgentSettings.from_environment({
            "ARTIO_ORCHESTRA_TENANT_ID": "xogta", "ARTIO_ORCHESTRA_PROJECT_ID": "finance",
            "ARTIO_ORCHESTRA_AGENT_ID": "finance-agent-a", "ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF": "finance-child",
            "ARTIO_ORCHESTRA_TRANSPORT": "postgres", "ARTIO_ORCHESTRA_BUS_DATABASE_FILE": secret_file(dsn),
            "ARTIO_ORCHESTRA_REPOSITORY_ROOT": str(ROOT), "ARTIO_ORCHESTRA_LOCAL_PRIVATE_DIRECTORY": str(directory / "private"),
        }), ready_file=directory / "ready")
        self.failure, self._read = None, []
        self._thread = threading.Thread(target=self._run)
        self._thread.start()

    def _run(self) -> None:
        try:
            self.application.run()
        except Exception as error:  # noqa: BLE001 - for the test to look at
            self.failure = error

    def dispatch(self, seconds: float = 0.0, **job):
        ran = self.directory / "ran-{}".format(len(list(self.directory.glob("ran-*"))))
        ran.touch()
        work = governed(code="import time; open({!r}, 'a').write('x'); time.sleep({})".format(str(ran), seconds),
                        runtime_identity_ref="irsa:finance-runner", **job)
        self.bus.publish(WORK, "finance", CODEC.encode(work))
        return work, ran

    def outcomes(self, work, seconds: float = 20):
        """Every final outcome of a dispatch, once there is one."""
        until = time.monotonic() + seconds
        ended = False
        while time.monotonic() < until and not ended:
            ended = self.failure is not None  # and once more after that: it may have reported first
            while (record := self.bus.poll(TopicNames.outcomes("xogta"), "test")) is not None:
                self.bus.acknowledge(record, "test")
                self._read.append(CODEC.decode_outcome(record.value))
            found = [each for each in self._read if each.envelope.correlation_id == work.envelope.message_id]
            if any(each.ended_at is not None for each in found):
                return found
            time.sleep(0.02)
        raise AssertionError("no outcome: {!r}".format(self.failure))

    def acknowledged(self) -> bool:
        until = time.monotonic() + 10
        while self.bus.lag(WORK, "artio-orchestra-agent-finance-agent-a") and time.monotonic() < until:
            time.sleep(0.02)
        return self.bus.lag(WORK, "artio-orchestra-agent-finance-agent-a") == 0

    def close(self) -> None:
        self.application.stop()
        self.application.stop()
        self._thread.join(timeout=30)
        self.application.close()
        self.bus.close()


@pytest.fixture
def running(postgres_dsn, tmp_path, database):
    value = Running(postgres_dsn, tmp_path)
    yield value
    value.close()


def test_a_run_goes_on_wherever_the_database_was_cut(running, database) -> None:
    """At every statement of a run, before it and after it."""
    for _ in range(2):  # the first run asks some things once and for all
        database.trace.clear()
        work, _ = running.dispatch(0.1)
        running.outcomes(work)
        assert running.acknowledged()
    statements = Counter(database.trace)
    assert len(statements) >= 10
    assert any("INSERT INTO agent_executions" in each for each in statements)
    # What only reads is cut the first time it comes, what writes each time.
    places = [
        (statement, time_it_comes) for statement, times in statements.items()
        for time_it_comes in range(1, (times if statement.startswith(("INSERT", "UPDATE")) else 1) + 1)]

    for statement, time_it_comes in places:
        for after in (False, True):
            running.application._consumer._look_again = 0.0
            database.cut_at(statement, time_it_comes, after)
            work, ran = running.dispatch(0.1)
            outcomes = running.outcomes(work)
            what = "{} {}. {}".format("after" if after else "before", time_it_comes, statement[:90])
            assert running.acknowledged(), what
            assert ran.read_text() == "x", what
            finals = {each.envelope.message_id: each for each in outcomes if each.ended_at is not None}
            assert [each.exit_code for each in finals.values()] == [0], what
            assert any(each.status is OutcomeStatus.RUNNING for each in outcomes), what
            assert database.was_cut, what
    assert running.failure is None


def test_a_job_that_ends_while_the_database_is_away_is_reported_afterwards(running, database) -> None:
    work, ran = running.dispatch(0.5)
    while ran.read_text() == "":
        time.sleep(0.02)
    database.go_away(2)
    time.sleep(1.5)
    assert running.application._outage is not None
    assert running.application._consumer.unreported() == [work.envelope.message_id]  # it is known here already

    [final] = [each for each in running.outcomes(work) if each.ended_at is not None]

    assert final.exit_code == 0
    assert (final.ended_at - final.started_at) < timedelta(seconds=1.4)  # when it ended, not when it could be said
    until = time.monotonic() + 5  # it is over once a whole round has gone well
    while running.application._outage is not None and time.monotonic() < until:
        time.sleep(0.01)
    assert running.application._outage is None


def test_a_jobs_time_limit_holds_while_the_database_is_away(running, database) -> None:
    work, ran = running.dispatch(30)
    while ran.read_text() == "":
        time.sleep(0.02)
    driver = running.application._consumer._drivers.resolve(RuntimeType.PYTHON)
    [execution] = driver._processes.values()
    database.go_away(3)
    time.sleep(0.5)
    execution.timeout_seconds = 1

    assert execution.process.wait(timeout=2) != 0
    [final] = [each for each in running.outcomes(work) if each.ended_at is not None]
    assert final.error == "local execution timed out"


def test_a_job_another_process_took_meanwhile_is_ended_here(running, database, postgres_dsn) -> None:
    work, ran = running.dispatch(30)
    while ran.read_text() == "":
        time.sleep(0.02)
    driver = running.application._consumer._drivers.resolve(RuntimeType.PYTHON)
    [execution] = driver._processes.values()
    database.go_away(1)
    with psycopg.connect(postgres_dsn, autocommit=True) as connection:
        connection.execute("UPDATE agent_executions SET owner = 'another', lease_expires_at = now() + interval '1 minute'")

    assert execution.process.wait(timeout=10) != 0
    time.sleep(0.3)
    assert running.failure is None and running.application._outage is None


def test_the_next_work_is_taken_when_the_database_is_back_and_not_when_the_job_has_ended(running, database) -> None:
    long, _ = running.dispatch(6)
    time.sleep(0.5)
    database.go_away(0.5)
    time.sleep(0.2)
    refused = governed(code="pass", runtime_identity_ref="")
    running.bus.publish(WORK, "finance", CODEC.encode(refused))

    [final] = [each for each in running.outcomes(refused, 4) if each.ended_at is not None]

    assert final.status is OutcomeStatus.FAILED and "runtime_identity_ref" in final.error
    assert running.application._consumer.local_jobs() == [long.envelope.message_id]


def test_a_file_that_came_while_the_database_was_away_releases_its_run(running, database, tmp_path) -> None:
    """Though the watch's time limit passed meanwhile, for longer than that."""
    landing, ran = tmp_path / "landing", tmp_path / "ran-watch"
    landing.mkdir()
    work = watching(landing, governed(
        code="open({!r}, 'a').write('x')".format(str(ran)), runtime_identity_ref="irsa:finance-runner"))
    running.bus.publish(WORK, "finance", CODEC.encode(work))  # it waits for one second
    until = time.monotonic() + 5
    while not running.application._consumer._waiting and time.monotonic() < until:
        time.sleep(0.01)
    database.go_away(2)
    (landing / "day.csv").write_text("1")

    [final] = [each for each in running.outcomes(work) if each.ended_at is not None]

    assert (final.exit_code, ran.read_text()) == (0, "x")


def test_a_file_releases_one_run_wherever_the_database_was_cut(running, database, tmp_path) -> None:
    landing, runs = tmp_path / "landing", tmp_path / "ran-watch"
    landing.mkdir()

    def deliver(day):
        work = watching(landing, governed(
            code="open({!r}, 'a').write('x')".format(str(runs)), runtime_identity_ref="irsa:finance-runner"))
        database.trace.clear()
        (landing / "day{}.csv".format(day)).write_text("1")
        running.bus.publish(WORK, "finance", CODEC.encode(work))
        [final] = {
            each.envelope.message_id: each for each in running.outcomes(work) if each.ended_at is not None}.values()
        assert running.acknowledged()
        return final

    assert deliver(0).exit_code == 0
    assert deliver(1).exit_code == 0
    statements = [each for each in dict.fromkeys(database.trace) if "agent_watch_arrivals" in each]
    assert len(statements) == 2  # to take it, and to see whose it is
    day = 1
    for statement in statements:
        for after in (False, True):
            day += 1
            database.cut_at(statement, 1, after)
            assert deliver(day).exit_code == 0
            assert database.was_cut
            assert runs.read_text() == "x" * (day + 1)


def test_a_run_refused_before_it_started_may_be_sent_again_wherever_it_was_cut(running, database) -> None:
    running.outcomes(running.dispatch()[0])
    [store] = {each for each in database.trace if "SET final_outcome = COALESCE" in each}
    database.cut_at(store, 1, False)
    work = governed(code="pass", runtime_identity_ref="")
    running.bus.publish(WORK, "finance", CODEC.encode(work))

    [final] = [each for each in running.outcomes(work) if each.ended_at is not None]

    assert database.was_cut and "runtime_identity_ref" in final.error
    assert state_of(final)["rows_must_not_be_resent"] is False


def test_an_agent_that_leaves_says_so_while_it_waits_for_its_jobs(running, monkeypatch) -> None:
    work, ran = running.dispatch(1.5)
    while ran.read_text() == "":
        time.sleep(0.02)
    process_once, failures = running.application._consumer.process_once, [ZeroDivisionError("a mistake")]

    def fails_once():
        if failures:
            raise failures.pop()
        return process_once()

    monkeypatch.setattr(running.application._consumer, "process_once", fails_once)
    assert running.outcomes(work)
    said = []
    while (record := running.bus.poll(TopicNames.heartbeats("xogta"), "test")) is not None:
        running.bus.acknowledge(record, "test")
        said.append(CODEC.decode_heartbeat(record.value).envelope.extra_attributes)
    assert json.loads(said[-1])[PAUSED_KEY]["reason"] == (
        "it stops because of an error (ZeroDivisionError) and waits for its jobs")


# ── what is an outage ──────────────────────────────────────────────────────


@pytest.mark.parametrize(("error", "passes"), (
    (psycopg.OperationalError("connection refused"), True),
    (psycopg.InterfaceError("the connection is closed"), True),
    (psycopg.errors.AdminShutdown("terminating connection"), True),
    (psycopg.errors.TooManyConnections("too many clients"), True),
    (psycopg.errors.ReadOnlySqlTransaction("cannot execute UPDATE in a read-only transaction"), True),
    (BrokerUnavailable("no answer"), True),
    (psycopg.errors.InvalidPassword("Passwort-Authentifizierung fehlgeschlagen"), False),
    (psycopg.errors.CannotConnectNow("the database system is starting up"), True),
    (psycopg.errors.InvalidCatalogName("nope"), False),
    (psycopg.errors.QueryCanceled("canceling statement due to user request"), False),
    (psycopg.errors.LockNotAvailable("could not obtain lock"), False),
    (psycopg.errors.ProgramLimitExceeded("too long"), False),
    (psycopg.OperationalError('FATAL:  password authentication failed for user "a"'), False),
    (psycopg.OperationalError('FATAL:  database "b" does not exist'), False),
    (psycopg.OperationalError("SSL error: certificate verify failed"), False),
    (psycopg.errors.UndefinedTable("no such table"), False),
    (ConnectionError("a token service"), False),
))
def test_an_outage_is_told_from_what_does_not_pass(error, passes) -> None:
    assert is_outage(error) is passes


def test_a_refused_password_is_no_outage(postgres_dsn) -> None:
    with pytest.raises(psycopg.OperationalError) as refused:
        outage.connect(postgres_dsn, user="nobody_of_that_name", password="wrong")
    assert not is_outage(refused.value)


def test_a_closed_port_is_an_outage_and_the_dsns_own_limits_stand(monkeypatch) -> None:
    with pytest.raises(psycopg.OperationalError) as refused:
        outage.connect("host=127.0.0.1 port=1 dbname=a user=b connect_timeout=3")
    assert is_outage(refused.value)
    seen = {}
    monkeypatch.setattr(
        outage.AnsweringConnection, "connect", lambda dsn, **keywords: seen.update(keywords) or SimpleNamespace())
    outage.connect("host=h connect_timeout=3")
    assert "connect_timeout" not in seen and seen["tcp_user_timeout"] == 20_000


def test_a_server_that_takes_the_connection_and_does_not_answer_is_given_up(postgres_dsn) -> None:
    connection = outage.connect(postgres_dsn, answer_seconds=0.5, autocommit=True)
    began = time.monotonic()
    with pytest.raises(psycopg.OperationalError, match="has not answered for 0.5 seconds") as silent:
        connection.execute("SELECT pg_sleep(30)")
    assert is_outage(silent.value) and connection.closed
    assert time.monotonic() - began < 3

    connection = outage.connect(postgres_dsn, answer_seconds=0.5, autocommit=True)
    assert connection.execute("SELECT 1").fetchone() == (1,)
    with connection.cursor() as cursor:
        run_ddl(cursor, ("SELECT pg_sleep(1.2)",))  # building an index takes as long as it takes
    assert connection.answer_seconds == 0.5
    connection.close()


def test_a_password_that_was_changed_is_read_again(postgres_dsn, tmp_path) -> None:
    path = tmp_path / "dsn"
    path.write_text("host=127.0.0.1 port=1 dbname=a user=b")
    path.chmod(0o600)
    dsn = secretenv.load("ARTIO_ORCHESTRA_BUS_DATABASE", {"ARTIO_ORCHESTRA_BUS_DATABASE_FILE": str(path)}, dsn=True)
    with pytest.raises(psycopg.OperationalError):
        outage.connect(dsn)
    path.write_text(postgres_dsn)

    outage.connect(dsn).close()

    path.unlink()  # some are gone once they have been read
    assert dsn.reread() == dsn == "host=127.0.0.1 port=1 dbname=a user=b"


# ── an Agent on another bus than its journal ───────────────────────────────


def application(bus, consumer, directory, monkeypatch, clock=time.monotonic, **parts):
    bus.close = lambda: None
    return AgentApplication(replace(
        AgentSettings.from_environment({
            **{"ARTIO_ORCHESTRA_" + name: "x" for name in (
                "TENANT_ID", "PROJECT_ID", "AGENT_ID", "CHILD_AIRFLOW_REF", "REPOSITORY_ROOT", "KAFKA_BOOTSTRAP_SERVERS",
                "KAFKA_SASL_USERNAME", "KAFKA_SSL_CA_LOCATION", "KAFKA_SSL_CERTIFICATE_LOCATION",
                "KAFKA_SSL_KEY_LOCATION")},
            "ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE": secret_file("secret"),
            "ARTIO_ORCHESTRA_JOURNAL_DATABASE": "postgresql://journal.internal/a"}), heartbeat_seconds=0.1),
        bus=bus, consumer=consumer, ready_file=directory / "ready", monotonic_clock=clock, **parts)


def test_a_paused_agent_says_so_and_the_master_shows_it(tmp_path, postgres_dsn, monkeypatch) -> None:
    monkeypatch.setattr(agent_app, "OUTAGE_RETRY_SECONDS", 0.2)
    bus, store = InMemoryBus(), PostgresExecutionStore(postgres_dsn)
    publish(bus, governed(code="import time; time.sleep(0.4)"))
    consumer = agent(bus, InterruptibleLocalCommandDriver(), store)
    find, calls = store.find, []

    def away(message_id):
        calls.append(1)
        if len(calls) < 4:
            raise psycopg.OperationalError("connection refused")
        return find(message_id)

    monkeypatch.setattr(store, "find", away)
    subject = application(bus, consumer, tmp_path, monkeypatch, heartbeat_reporter=ChildHeartbeatReporter(
        "finance-agent-a", "xogta", "finance", "finance-child", bus, CODEC))
    monkeypatch.setattr(consumer._reporter, "publish", _then(consumer._reporter.publish, lambda outcome: (
        subject.stop() if outcome.ended_at is not None else None)))
    began = datetime.now(timezone.utc)

    subject.run()

    beats = []
    while (record := bus.poll(TopicNames.heartbeats("xogta"), "test")) is not None:
        bus.acknowledge(record, "test")
        beats.append(CODEC.decode_heartbeat(record.value))
    paused = [each for each in beats if each.envelope.extra_attributes]
    assert paused and not beats[0].envelope.extra_attributes and not beats[-1].envelope.extra_attributes
    said = json.loads(paused[-1].envelope.extra_attributes)[PAUSED_KEY]
    assert said["reason"] == "the database does not answer (OperationalError)"

    master = PostgresHeartbeatStore(postgres_dsn)
    for beat, status in ((paused[-1], ChildHealthStatus.PAUSED), (beats[-1], ChildHealthStatus.HEALTHY)):
        master.record(beat)
        [child] = master.health_for_project(
            "finance", ["finance-child"], datetime.now(timezone.utc), timedelta(minutes=1))
        assert child.status is status
        if status is ChildHealthStatus.PAUSED:
            assert child.paused_since >= began and "does not answer" in child.paused_reason
        else:
            assert (child.paused_since, child.paused_reason) == (None, None)
    [child] = master.health_for_project("finance", ["finance-child"], datetime.now(timezone.utc) + timedelta(hours=1), timedelta(minutes=1))
    assert child.status is ChildHealthStatus.STALE


def _then(call, after):
    def both(*arguments, **keywords):
        value = call(*arguments, **keywords)
        after(value)
        return value
    return both


@pytest.mark.parametrize("in_hand", (False, True))
def test_only_an_idle_agent_leaves_after_ten_minutes(tmp_path, postgres_dsn, monkeypatch, caplog, in_hand) -> None:
    bus, store, clock = InMemoryBus(), PostgresExecutionStore(postgres_dsn), [0.0]
    if in_hand:
        publish(bus, governed(code="import time; time.sleep(60)"))
    driver = InterruptibleLocalCommandDriver()
    consumer = agent(bus, driver, store)
    consumer.process_once()

    def poll(*_):
        clock[0] += 60
        if clock[0] > 1200:
            subject.stop()
            driver.interrupt("the test is over")
        raise BrokerUnavailable("no answer")

    monkeypatch.setattr(bus, "poll", poll)
    subject = application(bus, consumer, tmp_path, monkeypatch, clock=lambda: clock[0])
    monkeypatch.setattr(subject._stop_requested, "wait", lambda seconds: clock.__setitem__(0, clock[0] + 15))

    if in_hand:
        subject.run()
        assert clock[0] > 1200
        reminders = [each for each in caplog.records if "still paused after" in each.message]
        assert reminders and all(each.levelname == "ERROR" for each in reminders) and len(reminders) <= 2
    else:
        with pytest.raises(BrokerUnavailable):
            subject.run()
        assert 600 <= clock[0] < 760


# ── what is in hand when it happens ────────────────────────────────────────


def test_a_submitted_job_whose_handle_could_not_be_stored_is_not_submitted_again(postgres_dsn, monkeypatch) -> None:
    class Service:
        submitted, cancelled = 0, 0

        def submit(self, *arguments, **keywords):
            self.submitted += 1
            return "h-1"

        def poll_status(self, handle):
            return RemoteStatus.SUCCEEDED

        def fetch_result(self, handle):
            return DriverResult(exit_code=0)

        def cancel(self, handle):
            self.cancelled += 1

    bus, store, service = InMemoryBus(), PostgresExecutionStore(postgres_dsn), Service()
    request = governed(**{**REMOTE, "runtime_type": RuntimeType.LAMBDA})
    publish(bus, request)
    attach, failures = store.attach_remote_handle, [1]

    def away(*arguments):
        if failures:
            failures.pop()
            raise psycopg.OperationalError("connection refused")
        return attach(*arguments)

    monkeypatch.setattr(store, "attach_remote_handle", away)
    consumer = agent(bus, ManagedServiceDriver({RuntimeType.LAMBDA: service}, execution_store=store), store)
    with pytest.raises(psycopg.OperationalError):
        consumer.process_once()

    assert consumer.process_once().exit_code == 0

    assert (service.submitted, service.cancelled) == (1, 0)
    assert store.get(request.envelope.message_id).remote_handle == "h-1"


def test_a_cancellation_is_carried_out_when_the_database_is_back(postgres_dsn, monkeypatch) -> None:
    from artio_orchestra_agent import CancellationConsumer

    bus, store, request = InMemoryBus(), PostgresExecutionStore(postgres_dsn), governed(code="import time; time.sleep(60)")
    publish(bus, request)
    consumer = agent(bus, InterruptibleLocalCommandDriver(), store)
    assert consumer.process_once() is None
    cancellations = CancellationConsumer("finance-agent-a", "xogta", "finance", bus, CODEC, consumer)
    bus.publish(TopicNames.control("xogta", "finance"), "finance", CODEC.encode(CancelExecution(
        command_id="22222222-2222-4222-8222-222222222222", tenant_id="xogta", project_id="finance",
        job_id=request.job_id, run_id=request.schedule_instance_id, target_message_id=request.envelope.message_id,
        target_agent_id="finance-agent-a", requested_by="operator", requested_at=request.envelope.timestamp)))
    delivered, poll = Counter(), bus.poll

    def once(topic, group):  # as Kafka does
        record = poll(topic, group)
        if record is None or delivered[(topic, record.offset)]:
            return None
        delivered[(topic, record.offset)] += 1
        return record

    monkeypatch.setattr(bus, "poll", once)
    finish, failures = store.finish, [1]

    def away(*arguments):
        if failures:
            failures.pop()
            raise psycopg.OperationalError("connection refused")
        return finish(*arguments)

    monkeypatch.setattr(store, "finish", away)
    with pytest.raises(psycopg.OperationalError):
        cancellations.process_once()

    assert cancellations.process_once().status is OutcomeStatus.CANCELLED
    assert consumer.in_hand() == 0
