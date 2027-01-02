"""Runs that ended one way and were reported another, or never as over."""

import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest

from artio_orchestra_agent import PostgresExecutionStore, drivers, local_process
from artio_orchestra_agent.drivers import InterruptibleLocalCommandDriver
from artio_orchestra_agent.local_process import JobProcess, end_groups
from artio_orchestra_core import OutcomeStatus
from artio_orchestra_core.outcome_attributes import RUN_STATE_KEY
from artio_orchestra_kafka import InMemoryBus
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from tests.unit.test_committed_pending import Master
from tests.unit.test_jobs_in_other_hands import sleeper
from tests.unit.test_local_pod_isolation import _isolation_or_skip
from tests.unit.test_retention_safety import OLD
from tests.unit.test_rows_that_may_have_committed import agent, governed, publish, to_its_end
from tests.unit.test_scheduler_state_store import outcome


def plain(code: str):
    """A job without governance."""
    work = governed(code=code)
    return replace(work, envelope=replace(work.envelope, extra_attributes=b""))


# ── a NUL, which PostgreSQL does not store ─────────────────────────────────


PRINTS_NUL = "import sys; print('x\\0y'); sys.stderr.write('a\\0b'); sys.exit(1)"


def test_the_run_of_a_job_that_prints_a_nul_ends(postgres_dsn) -> None:
    bus, store = InMemoryBus(), PostgresSchedulerStateStore(postgres_dsn)
    publish(bus, plain(PRINTS_NUL))

    ended = to_its_end(agent(bus, InterruptibleLocalCommandDriver(), PostgresExecutionStore(postgres_dsn)))

    assert store.record_outcome(ended)
    run = store.get_run("finance", ended.run_id)
    assert (run.status, run.error, run.outputs["stdout"]) == (OutcomeStatus.FAILED, "a\\x00b", "x\\x00y\n")


def test_the_master_takes_a_nul_from_an_earlier_agent(postgres_dsn) -> None:
    master = Master(postgres_dsn)
    run = outcome(OutcomeStatus.FAILED, OLD)
    state = {"rows_must_not_be_resent": True, "guidance": "look\0there", "bundle_received": False}
    run = replace(run, error="a\0b", outputs={"param.day": "1\0"}, envelope=replace(
        run.envelope, extra_attributes=json.dumps({RUN_STATE_KEY: state}).encode()))

    master.receive(run)

    kept = master.states.get_run("finance", run.run_id)
    assert (kept.status, kept.error) == (OutcomeStatus.FAILED, "a\\x00b")
    assert kept.evidence["run_state"]["guidance"] == "look\\x00there"


# ── the log file ───────────────────────────────────────────────────────────


def test_a_job_goes_on_when_its_log_file_cannot_be_written(tmp_path, monkeypatch) -> None:
    class FullDisk:
        def write(self, chunk):
            raise OSError(28, "No space left on device")

        close = flush = lambda self: self.write(b"")

    monkeypatch.setattr(drivers, "open", lambda *_: FullDisk(), raising=False)
    bus = InMemoryBus()
    publish(bus, plain(
        "import time\nprint('one', flush=True); time.sleep(0.5); print('two', flush=True); print('three', flush=True)"))

    ended = to_its_end(agent(bus, InterruptibleLocalCommandDriver(log_directory=tmp_path)))

    assert (ended.status, ended.outputs["stdout"]) == (OutcomeStatus.SUCCESS, "one\ntwo\nthree\n")


# ── what the first process leaves behind ───────────────────────────────────


@pytest.mark.parametrize("sandbox", (False, True))
def test_a_loader_in_the_background_that_writes_elsewhere_is_waited_for(tmp_path, sandbox) -> None:
    """It does not hold the job's output: nohup loader > its.log 2>&1 &"""
    isolation = _isolation_or_skip([], {}) if sandbox else None
    rows = tmp_path / "rows"
    loader = "import time\nfor _ in range(5):\n    open({!r}, 'a').write('x'); time.sleep(0.2)".format(str(rows))
    bus = InMemoryBus()
    publish(bus, plain(
        "import subprocess, sys; subprocess.Popen([sys.executable, '-c', {!r}], "
        "stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)".format(loader)))

    ended = to_its_end(agent(bus, InterruptibleLocalCommandDriver(isolation=isolation)))

    assert ended.status is OutcomeStatus.SUCCESS
    assert rows.read_text() == "x" * 5


# ── a retry on a host whose clock is behind ────────────────────────────────


@pytest.mark.parametrize("status", (OutcomeStatus.SUCCESS, OutcomeStatus.FAILED))
def test_a_retry_comes_after_what_it_retries_whatever_its_clock_says(postgres_dsn, status) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    store.record_outcome(outcome(OutcomeStatus.FAILED, OLD, run_id="run-1"))
    first = store.get_run("finance", "run-1").attempts[0].attempt_id
    again = {"run_id": "run-1", "attempt_number": 1, "parent_attempt_id": first}

    store.record_outcome(outcome(OutcomeStatus.RUNNING, OLD - timedelta(minutes=2), **again))
    assert store.get_run("finance", "run-1").status is OutcomeStatus.RUNNING
    store.record_outcome(replace(outcome(status, OLD - timedelta(minutes=1), **again), error="the retry's"))

    run = store.get_run("finance", "run-1")
    assert (run.status, run.error) == (status, "the retry's")
    assert [attempt.status for attempt in run.attempts] == [OutcomeStatus.FAILED, status]
    assert store.current_state().outcomes[("finance", run.job_id)] is status


# ── the process in the journal ─────────────────────────────────────────────


def test_a_job_is_known_again_by_an_agent_with_another_time_zone(monkeypatch) -> None:
    monkeypatch.setattr(local_process, "_PROC", local_process.Path("/nowhere"))  # as on macOS
    process = sleeper()
    try:
        monkeypatch.setenv("TZ", "America/Toronto")
        kept = JobProcess.of(process.pid)
        monkeypatch.setenv("TZ", "Asia/Kolkata")
        assert kept.started and kept.runs() is True
    finally:
        assert end_groups([process]) == []


def test_a_job_whose_start_time_could_not_be_seen_is_not_taken_for_gone(monkeypatch) -> None:
    """An Agent that took it for gone would start it a second time beside itself."""
    process = sleeper()
    try:
        with monkeypatch.context() as blind:
            blind.setattr(local_process, "_started", lambda pid: None)
            kept = JobProcess.of(process.pid)
        assert kept.started == "" and kept.runs() is True
    finally:
        assert end_groups([process]) == []


def test_the_journal_has_the_process_as_it_was_when_it_started(postgres_dsn, monkeypatch) -> None:
    """Also when the journal did not answer until that had ended."""
    from artio_orchestra_agent.execution_store import JobJournal

    bus, request, kept = InMemoryBus(), plain("import time; time.sleep(1)"), []
    publish(bus, request)
    answers = iter((False, True))

    def job_started(self, message_id, process):
        if not next(answers):
            raise ConnectionError("the database")
        kept.append(JobProcess.from_text(process))
        return True

    monkeypatch.setattr(JobJournal, "job_started", job_started)
    driver = InterruptibleLocalCommandDriver()
    consumer = agent(bus, driver, PostgresExecutionStore(postgres_dsn))
    assert consumer.process_once() is None
    process = driver._processes[request.envelope.message_id].process
    seen = JobProcess.of(process.pid)
    process.wait()

    assert to_its_end(consumer).status is OutcomeStatus.SUCCESS
    assert kept[0].pid == process.pid and kept[0].started and kept[0].at <= seen.at


# ── a job longer than its token ────────────────────────────────────────────


@pytest.mark.parametrize(("lasts", "exit_code", "said"), ((-1, 1, True), (3600, 1, False), (-1, 0, False)))
def test_a_run_that_failed_after_its_token_had_expired_says_so(lasts, exit_code, said) -> None:
    class Identity:
        expires_at = datetime.now(timezone.utc) + timedelta(seconds=lasts)

        def __init__(self, plan):
            self.plan = plan

        def close(self):
            pass

    class Identities:
        open = staticmethod(Identity)

    bus = InMemoryBus()
    publish(bus, plain("import sys; sys.stderr.write('vault: 401'); sys.exit({})".format(exit_code)))

    ended = to_its_end(agent(bus, InterruptibleLocalCommandDriver(), identities=Identities()))

    assert ended.error.startswith("vault: 401")
    assert ("had expired at" in ended.error) is said
