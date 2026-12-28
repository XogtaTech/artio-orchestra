"""An Agent process that ends while a local job runs, with real processes.

Told to stop, it sees its jobs out and reports them. Killed, it cannot, and
the next one does not run a governed job a second time.
"""

import os
import signal
import subprocess
import sys
import time
from pathlib import Path

import psycopg
import pytest

from artio_orchestra_agent.local_process import JobProcess, group_exists
from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_core import ContractCodec, OutcomeStatus
from artio_orchestra_kafka import TopicNames
from artio_orchestra_kafka.postgres_bus import PostgresBus
from tests.secret_files import secret_file
from tests.unit.test_rows_that_may_have_committed import governed, state_of, watching

ROOT = Path(__file__).resolve().parents[2]
CODEC = ContractCodec(ROOT)


class Estate:
    def __init__(self, dsn: str, directory: Path) -> None:
        self.dsn, self.ran = dsn, directory / "ran"
        self.bus = PostgresBus(dsn, idle_pause_seconds=0.0, agent_journal=True)
        self.journal = PostgresExecutionStore(dsn)
        self.agents, self._read = [], []

    def dispatch(self, seconds: float, ignore_term: bool = False, **job):
        code = "import signal, subprocess, sys, time\n"
        if ignore_term:
            code += "signal.signal(signal.SIGTERM, signal.SIG_IGN)\n"
        code += (
            "f = open({!r}, 'a')\nf.write('start '); f.flush()\ntime.sleep({})\nf.write('commit '); f.flush()"
        ).format(str(self.ran), seconds)
        work = governed(code=code, runtime_identity_ref="irsa:finance-runner", **job)
        self.bus.publish(TopicNames.work("xogta", "finance"), "finance", CODEC.encode(work))
        return work

    def start_agent(self, **settings) -> subprocess.Popen:
        environment = {
            **{name: value for name, value in os.environ.items() if not name.startswith("ARTIO_")},
            "ARTIO_ORCHESTRA_TENANT_ID": "xogta", "ARTIO_ORCHESTRA_PROJECT_ID": "finance",
            "ARTIO_ORCHESTRA_AGENT_ID": "finance-agent-a", "ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF": "finance-child",
            "ARTIO_ORCHESTRA_TRANSPORT": "postgres", "ARTIO_ORCHESTRA_BUS_DATABASE_FILE": secret_file(self.dsn),
            "ARTIO_ORCHESTRA_REPOSITORY_ROOT": str(ROOT), "ARTIO_ORCHESTRA_HEARTBEAT_SECONDS": "0.5",
            "ARTIO_ORCHESTRA_EXECUTION_LEASE_SECONDS": "2",
            **{"ARTIO_ORCHESTRA_" + name.upper(): str(value) for name, value in settings.items()},
        }
        self.agents.append(subprocess.Popen(
            [sys.executable, "-m", "artio_orchestra_agent"], env=environment, cwd=ROOT,
            stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL))
        return self.agents[-1]

    def until(self, what, seconds: float = 40):
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            answer = what()
            if answer:
                return answer
            time.sleep(0.05)
        raise AssertionError("did not happen in {}s".format(seconds))

    def started(self):
        return self.until(lambda: self.ran.exists() and "start" in self.ran.read_text())

    def finals(self):
        while (record := self.bus.poll(TopicNames.outcomes("xogta"), "test")) is not None:
            self.bus.acknowledge(record, "test")
            outcome = CODEC.decode_outcome(record.value)
            if outcome.status is not OutcomeStatus.RUNNING:
                self._read.append(outcome)
        return self._read

    def heartbeats(self) -> int:
        return self.bus.lag(TopicNames.heartbeats("xogta"), "nobody")

    def redeliver(self) -> None:
        """What the bus does five minutes after a process claimed it."""
        with psycopg.connect(self.dsn, autocommit=True) as connection:
            connection.execute(
                "UPDATE artio_orchestra_bus_leases SET lease_expires_at = now() WHERE owner <> 'acked'")

    def close(self) -> None:
        for process in self.agents:
            process.kill()
            process.wait()
        self.bus.close()
        self.journal.close()


@pytest.fixture
def estate(postgres_dsn, tmp_path):
    value = Estate(postgres_dsn, tmp_path)
    yield value
    value.close()


def test_an_agent_told_to_stop_sees_its_job_out_and_takes_no_other(estate) -> None:
    first = estate.dispatch(3)
    agent = estate.start_agent()
    estate.started()
    beats = estate.heartbeats()

    agent.send_signal(signal.SIGTERM)
    second = estate.dispatch(0)
    assert agent.wait(timeout=30) == 0

    assert estate.ran.read_text() == "start commit "
    [outcome] = estate.finals()
    assert outcome.envelope.correlation_id == first.envelope.message_id
    assert outcome.exit_code == 0
    assert estate.heartbeats() > beats + 2  # the Master goes on seeing the Agent
    assert estate.journal.find(second.envelope.message_id) is None

    estate.redeliver()
    estate.start_agent()
    estate.until(lambda: len(estate.finals()) == 2)
    assert estate.ran.read_text() == "start commit start commit "
    assert estate.finals()[1].envelope.correlation_id == second.envelope.message_id


@pytest.mark.parametrize("how", ("limit", "second signal"))
def test_a_job_that_does_not_end_in_time_is_ended_and_reported(estate, how) -> None:
    work = estate.dispatch(60, ignore_term=True)
    agent = estate.start_agent(stop_limit_seconds=1 if how == "limit" else 600)
    estate.started()
    process = estate.until(lambda: JobProcess.from_text(estate.journal.get(work.envelope.message_id).local_job))

    agent.send_signal(signal.SIGTERM)
    if how == "second signal":
        time.sleep(1)
        assert agent.poll() is None
        agent.send_signal(signal.SIGTERM)

    [outcome] = estate.until(estate.finals)
    assert not group_exists(process.pid)  # gone before its run is called over
    assert agent.wait(timeout=30) == 0
    assert "told to stop" in outcome.error
    assert state_of(outcome)["rows_must_not_be_resent"] is True
    assert estate.ran.read_text() == "start "
    assert estate.journal.get(work.envelope.message_id).status == "COMPLETED"


def test_a_job_waiting_its_turn_when_the_agent_stops_is_run_by_the_next(estate) -> None:
    """Without isolation jobs run one at a time; the second is in the journal."""
    estate.dispatch(2)
    waits = estate.dispatch(0)
    agent = estate.start_agent()
    estate.until(lambda: estate.journal.find(waits.envelope.message_id))
    if estate.journal.get(waits.envelope.message_id).local_job != "HELD":
        pytest.skip("this host isolates jobs, so none waits")
    agent.send_signal(signal.SIGTERM)
    agent.wait(timeout=30)
    assert estate.ran.read_text() == "start commit "

    estate.redeliver()
    estate.start_agent()

    estate.until(lambda: len(estate.finals()) == 2)
    assert [outcome.exit_code for outcome in estate.finals()] == [0, 0]
    assert estate.ran.read_text() == "start commit start commit "


def test_a_governed_job_whose_agent_was_killed_is_ended_once_when_it_is_gone_and_not_run_again(estate) -> None:
    work = estate.dispatch(8)
    agent = estate.start_agent()
    estate.started()
    estate.until(lambda: JobProcess.from_text(estate.journal.get(work.envelope.message_id).local_job))
    agent.kill()
    agent.wait()
    estate.redeliver()
    estate.start_agent()

    [outcome] = estate.until(estate.finals)

    assert estate.ran.read_text() == "start commit "  # it was still at work: not called over before
    assert "no longer runs" in outcome.error
    assert state_of(outcome)["rows_must_not_be_resent"] is True
    time.sleep(1)
    assert len(estate.finals()) == 1 and estate.ran.read_text() == "start commit "


def test_a_job_that_is_declared_repeatable_is_run_again(estate) -> None:
    work = estate.dispatch(3, repeatable=True)
    agent = estate.start_agent()
    estate.started()
    estate.until(lambda: JobProcess.from_text(estate.journal.get(work.envelope.message_id).local_job))
    agent.kill()
    agent.wait()
    estate.redeliver()
    estate.start_agent()

    [outcome] = estate.until(estate.finals)

    assert estate.ran.read_text() == "start commit start commit "  # one after the other, never both
    assert outcome.exit_code == 0


def test_a_file_that_stays_releases_one_run_across_a_restart_and_in_two_replicas(estate, tmp_path) -> None:
    landing = tmp_path / "landing"
    landing.mkdir()
    (landing / "day1.csv").write_text("1")

    def dispatch():
        work = watching(landing, governed(
            code="open({!r}, 'a').write('x')".format(str(estate.ran)), runtime_identity_ref="irsa:finance-runner"))
        estate.bus.publish(TopicNames.work("xogta", "finance"), "finance", CODEC.encode(work))

    first = estate.start_agent()
    dispatch()
    estate.until(estate.finals)
    first.send_signal(signal.SIGTERM)
    first.wait(timeout=30)
    estate.start_agent()
    estate.start_agent()
    for number in (2, 3):
        dispatch()
        estate.until(lambda number=number: len(estate.finals()) == number)

    assert [outcome.status for outcome in estate.finals()[1:]] == [OutcomeStatus.SKIPPED] * 2
    assert "released a run before" in estate.finals()[1].error
    assert estate.ran.read_text() == "x"


def test_a_replica_leaves_a_job_to_the_one_that_runs_it(estate) -> None:
    """The bus gives the dispatch to another after five minutes, however well it goes."""
    estate.dispatch(6)
    estate.start_agent()
    estate.started()
    estate.redeliver()
    estate.start_agent()

    [outcome] = estate.until(estate.finals)

    assert outcome.exit_code == 0
    time.sleep(1)
    assert len(estate.finals()) == 1 and estate.ran.read_text() == "start commit "
