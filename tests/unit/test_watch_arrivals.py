"""A file releases one run: across restarts, replicas and retries."""

import json
import os
import threading
import time
from dataclasses import replace
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from artio_orchestra_agent import PostgresExecutionStore
from artio_orchestra_agent.drivers import InterruptibleLocalCommandDriver
from artio_orchestra_agent.generic_dag import GenericDagInterpreter
from artio_orchestra_agent.local_triggers import LocalConditionEvaluator, MarkerRefused, WatchUndecided
from artio_orchestra_agent.watch_arrivals import Arrival, Watch
from artio_orchestra_core import OutcomeStatus, RuntimeType, TriggerContext, TriggerType
from artio_orchestra_kafka import InMemoryBus
from artio_orchestra_master import run_evidence
from tests.unit.test_outcome_is_kept_until_published import finals
from tests.unit.test_rows_that_may_have_committed import agent, governed, publish, state_of, to_its_end

NOW = datetime.now(timezone.utc)
DAY = 24 * 3600


class Feed:
    """A job that waits for files in a directory, and Agent processes that look."""

    def __init__(self, dsn, directory) -> None:
        self.dsn, self.directory = dsn, directory / "landing"
        self.directory.mkdir()

    def dispatch(self, repeatable=False, governance=True, **details):
        request = governed(repeatable=repeatable, code="pass")
        if not governance:
            request = replace(request, envelope=replace(request.envelope, extra_attributes=b""))
        return replace(request, trigger_context=TriggerContext(
            trigger_type=TriggerType.FILE_WATCH, triggered_at=NOW, scheduled_for=NOW,
            details={"watch_path": str(self.directory), "file_pattern": "*.csv", **details}))

    def file(self, name="feed.csv", text="1", age: float = 0):
        path = self.directory / name
        path.write_text(text)
        if age:
            os.utime(path, (time.time() - age,) * 2)
        return path

    def process(self) -> LocalConditionEvaluator:
        """A new Agent process: only the journal carries over."""
        return LocalConditionEvaluator(PostgresExecutionStore(self.dsn).watch_arrivals("agent-a"))

    def releases(self, process, request) -> list:
        plan = GenericDagInterpreter().interpret(request)
        return [os.path.basename(path) for path in process.released_files(plan)] if process.ready(plan, NOW) else []

    def used_before(self) -> None:
        """The journal of an Agent that has run jobs with an earlier version."""
        PostgresExecutionStore(self.dsn).start("m-old", "run-old", RuntimeType.PYTHON, NOW)


@pytest.fixture
def feed(postgres_dsn, tmp_path):
    return Feed(postgres_dsn, tmp_path)


def test_a_file_that_stays_releases_no_other_run_in_any_process(feed) -> None:
    feed.file()
    first, other = feed.process(), feed.process()
    assert feed.releases(first, feed.dispatch()) == ["feed.csv"]

    for process in (first, other, feed.process()):
        assert feed.releases(process, feed.dispatch()) == []


def test_a_file_written_again_or_touched_is_another_arrival(feed) -> None:
    """A flag file says the same every day; what counts is that it was written."""
    feed.file(age=2 * DAY)
    assert feed.releases(feed.process(), feed.dispatch()) == ["feed.csv"]

    feed.file(age=DAY)
    assert feed.releases(feed.process(), feed.dispatch()) == ["feed.csv"]
    assert feed.releases(feed.process(), feed.dispatch()) == []
    (feed.directory / "feed.csv").touch()
    assert feed.releases(feed.process(), feed.dispatch()) == ["feed.csv"]


def test_only_what_is_new_releases_the_next_run(feed) -> None:
    feed.file("day1.csv")
    assert feed.releases(feed.process(), feed.dispatch()) == ["day1.csv"]
    feed.file("day2.csv")

    assert feed.releases(feed.process(), feed.dispatch()) == ["day2.csv"]


def test_the_same_dispatch_is_released_again_wherever_it_goes(feed) -> None:
    """The process it was given to went away before it had started the job."""
    feed.file()
    request = feed.dispatch()
    assert feed.releases(feed.process(), request) == ["feed.csv"]

    assert feed.releases(feed.process(), request) == ["feed.csv"]


def test_of_two_processes_that_see_a_file_at_once_one_gets_it(feed) -> None:
    for round_ in range(10):
        feed.file("day{}.csv".format(round_))
        requests, processes, got = [feed.dispatch() for _ in range(4)], [feed.process() for _ in range(4)], []
        together = threading.Barrier(4)

        def look(process, request, together=together, got=got):
            together.wait()
            got.append(feed.releases(process, request))

        threads = [threading.Thread(target=look, args=each) for each in zip(processes, requests, strict=True)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert sorted(got) == [[], [], [], ["day{}.csv".format(round_)]]


def test_one_agents_files_are_not_anothers(feed) -> None:
    """Each looks on its own host."""
    feed.file()
    assert feed.releases(feed.process(), feed.dispatch()) == ["feed.csv"]
    other = LocalConditionEvaluator(PostgresExecutionStore(feed.dsn).watch_arrivals("agent-b"))

    assert feed.releases(other, feed.dispatch()) == ["feed.csv"]


def test_a_file_waits_for_its_dispatch_though_another_looks_first(feed) -> None:
    """The process it had released went away before the job started. In the
    next one another dispatch of the job looks before it does."""
    feed.file()
    first, following = feed.dispatch(), feed.dispatch()
    assert feed.releases(feed.process(), first) == ["feed.csv"]
    process = feed.process()
    assert feed.releases(process, following) == []

    assert feed.releases(process, first) == ["feed.csv"]

    feed.file("next.csv")
    assert feed.releases(process, following) == ["next.csv"]


@pytest.mark.parametrize("restarted", (True, False))
def test_control_files_that_are_there_together_get_a_run_each(feed, restarted) -> None:
    for name, day, age in (("b.csv", 1, 30), ("c.csv", 2, 20), ("a.csv", 3, 10)):
        feed.file(name, json.dumps({"day": day}), age=age)
    process, days = feed.process(), []
    for _ in range(3):
        request = feed.dispatch(marker="json")
        assert len(feed.releases(process, request)) == 1
        process = feed.process() if restarted else process
        [name] = feed.releases(process, request)  # the same one, wherever it goes
        plan = GenericDagInterpreter().interpret(request)
        days.append((name, process.environment_for(plan)["ARTIO_ORCHESTRA_PARAM_DAY"]))
        assert len(process.consumed(plan)) == 1

    assert days == [("b.csv", "1"), ("c.csv", "2"), ("a.csv", "3")]


@pytest.mark.parametrize(("marker", "is_one"), (("ctl", True), ("done", True), ("true", True), ("false", False), ("", False)))
def test_whatever_makes_a_control_file_makes_it_for_the_run_and_for_its_end(feed, marker, is_one) -> None:
    feed.file("a.csv", "done", age=20)
    feed.file("b.csv", "done", age=10)
    process, request = feed.process(), feed.dispatch(marker=marker)

    assert feed.releases(process, request) == (["a.csv"] if is_one else ["a.csv", "b.csv"])

    process.consumed(GenericDagInterpreter().interpret(request))
    assert sorted(os.listdir(feed.directory)) == (["a.csv.used", "b.csv"] if is_one else ["a.csv", "b.csv"])


def test_a_control_file_that_came_late_with_an_old_time_does_not_take_anothers_place(feed) -> None:
    feed.file("b.csv", "{}", age=10)
    request = feed.dispatch(marker="json")
    assert feed.releases(feed.process(), request) == ["b.csv"]
    feed.file("a.csv", "{}", age=20)

    assert feed.releases(feed.process(), request) == ["b.csv"]
    assert feed.releases(feed.process(), feed.dispatch(marker="json")) == ["a.csv"]


def test_a_name_that_is_no_text(feed) -> None:
    name = os.fsdecode(b"Stra\xdfe.csv")
    try:
        feed.file(name)
    except OSError:
        pytest.skip("this file system takes no such name")
    failed = feed.dispatch()
    assert feed.releases(feed.process(), failed) == [name]

    assert feed.releases(feed.process(), feed.dispatch()) == []
    retry = feed.dispatch(action_type="RERUN", origin_correlation_id=failed.envelope.message_id)
    assert feed.releases(feed.process(), retry) == [name]


def test_a_path_that_is_no_text_is_kept_as_one_that_is(feed) -> None:
    arrivals = feed.process().arrivals
    odd, plain = Arrival(os.fsdecode(b"/landing/Stra\xdfe.csv"), 1, 1), Arrival("/landing/ok.csv", 1, 1)
    watch = Watch("finance", "feed", "m-1", asks=False)

    assert arrivals.take(watch, [odd, plain]) == [odd, plain]
    assert [each.path for each in arrivals.that_released(watch, "m-1")] == ["/landing/Stra\\udcdfe.csv", "/landing/ok.csv"]


# ── a retry ────────────────────────────────────────────────────────────────


def test_a_retry_runs_on_its_files_in_any_process_and_on_no_others(feed) -> None:
    feed.file("day1.csv")
    failed = feed.dispatch()
    assert feed.releases(feed.process(), failed) == ["day1.csv"]
    feed.file("day2.csv")

    retry, process = feed.dispatch(action_type="RERUN", origin_correlation_id=failed.envelope.message_id), feed.process()
    assert feed.releases(process, retry) == ["day1.csv"]

    assert feed.releases(process, feed.dispatch()) == ["day2.csv"]
    assert feed.releases(feed.process(), feed.dispatch()) == []


def test_a_retry_has_the_parameters_of_its_own_control_file(feed) -> None:
    """A later one can be the older by its time: copies keep that."""
    feed.file("day1.csv", json.dumps({"day": 1}), age=60)
    failed = feed.dispatch(marker="json")
    assert feed.releases(feed.process(), failed) == ["day1.csv"]
    feed.file("day2.csv", json.dumps({"day": 2}), age=DAY)

    days = []
    for request in (
        feed.dispatch(marker="json", action_type="RERUN", origin_correlation_id=failed.envelope.message_id),
        feed.dispatch(marker="json"),
    ):
        process = feed.process()
        assert len(feed.releases(process, request)) == 1
        days.append(process.environment_for(GenericDagInterpreter().interpret(request))["ARTIO_ORCHESTRA_PARAM_DAY"])

    assert days == ["1", "2"]


def test_a_retry_that_finds_its_file_written_again_uses_that_up_too(feed) -> None:
    feed.file(text="a part of it", age=60)
    failed = feed.dispatch()
    assert feed.releases(feed.process(), failed) == ["feed.csv"]
    feed.file(text="all of it")
    retry = feed.dispatch(action_type="RERUN", origin_correlation_id=failed.envelope.message_id)

    assert feed.releases(feed.process(), retry) == ["feed.csv"]

    assert feed.releases(feed.process(), feed.dispatch()) == []


def test_a_retry_does_not_load_what_another_run_has(feed) -> None:
    """The next day's file came under the same name, and was run on."""
    feed.file(text="day 1", age=60)
    failed = feed.dispatch()
    assert feed.releases(feed.process(), failed) == ["feed.csv"]
    feed.file(text="day 2")
    assert feed.releases(feed.process(), feed.dispatch()) == ["feed.csv"]
    retry = feed.dispatch(action_type="RERUN", origin_correlation_id=failed.envelope.message_id)

    with pytest.raises(ValueError, match="was written again since, and released another run"):
        feed.releases(feed.process(), retry)


def test_a_retry_of_a_run_from_before_uses_up_the_files_it_takes(feed) -> None:
    feed.file()
    retry = feed.dispatch(action_type="RERUN", origin_correlation_id="m-from-before")
    assert feed.releases(feed.process(), retry) == ["feed.csv"]

    assert feed.releases(feed.process(), feed.dispatch()) == []


def test_a_control_file_that_is_refused_has_released_nothing(feed) -> None:
    feed.file("day.csv", '{"a-b": 1, "a_b": 2}')
    for _ in range(2):
        with pytest.raises(MarkerRefused):
            feed.releases(feed.process(), feed.dispatch(marker="json"))
    feed.file("day.csv", '{"a-b": 1}')

    assert feed.releases(feed.process(), feed.dispatch(marker="json")) == ["day.csv"]


# ── the first start of this version ────────────────────────────────────────


def test_half_a_character_in_a_control_file_does_not_hold_the_run_up(feed) -> None:
    """Neither the journal nor a message takes one: the run was tried without end, and stayed active."""
    feed.file("day.csv", '{"business_date": "2026-12-27", "note": "caf\\ud83d"}')
    bus, store = InMemoryBus(), PostgresExecutionStore(feed.dsn)
    request = feed.dispatch(marker="json")
    publish(bus, request)

    to_its_end(agent(bus, InterruptibleLocalCommandDriver(), store))

    [outcome] = finals(bus)
    assert outcome.outputs["param.business_date"] == "2026-12-27" and outcome.outputs["param.note"] == "caf\\ud83d"
    assert store.get(request.envelope.message_id).status == "COMPLETED"


def test_files_from_before_the_upgrade_are_asked_about_once(feed) -> None:
    feed.used_before()
    feed.file("old1.csv", age=DAY)
    feed.file("old2.csv", age=2 * DAY)
    process, asking = feed.process(), feed.dispatch()
    with pytest.raises(WatchUndecided, match=r"2 file\(s\).*old1.csv, old2.csv.*Touch those"):
        feed.releases(process, asking)
    with pytest.raises(WatchUndecided):  # delivered again, before it could be reported
        feed.releases(feed.process(), asking)

    assert feed.releases(feed.process(), feed.dispatch()) == []
    (feed.directory / "old2.csv").touch()
    feed.file("new.csv")
    assert sorted(feed.releases(feed.process(), feed.dispatch())) == ["new.csv", "old2.csv"]


@pytest.mark.parametrize("kind", ({"repeatable": True}, {"governance": False}))
def test_other_jobs_run_on_them_as_before(feed, kind) -> None:
    feed.used_before()
    feed.file(age=DAY)

    assert feed.releases(feed.process(), feed.dispatch(**kind)) == ["feed.csv"]
    assert feed.releases(feed.process(), feed.dispatch(**kind)) == []


def test_a_new_installation_asks_nothing(feed) -> None:
    feed.file(age=DAY)

    assert feed.releases(feed.process(), feed.dispatch()) == ["feed.csv"]


def test_what_came_since_the_upgrade_is_asked_about_neither(feed) -> None:
    """A job that runs once a week looks for the first time days later."""
    feed.used_before()
    feed.process()
    feed.file(age=-60)

    assert feed.releases(feed.process(), feed.dispatch()) == ["feed.csv"]


def test_the_run_that_asks_waits_for_a_person(feed) -> None:
    feed.used_before()
    feed.file("old.csv", age=DAY)
    bus = InMemoryBus()
    request = feed.dispatch()
    publish(bus, request)

    outcome = to_its_end(agent(bus, InterruptibleLocalCommandDriver(), PostgresExecutionStore(feed.dsn)))

    assert outcome.status is OutcomeStatus.FAILED and "old.csv" in outcome.error
    state = state_of(outcome)
    assert state["rows_must_not_be_resent"] is True and "Touch those that are to be loaded" in state["guidance"]
    assert run_evidence.may_have_committed(outcome)
    assert [each.envelope.message_id for each in finals(bus)] == [outcome.envelope.message_id]
    assert json.loads(outcome.envelope.extra_attributes)


# ── how long it is kept ────────────────────────────────────────────────────


def test_an_arrival_is_kept_while_its_file_is_seen_and_four_hundred_days_after(feed) -> None:
    for name in ("gone.csv", "stays.csv"):
        feed.file(name)
    process = feed.process()
    assert len(feed.releases(process, feed.dispatch())) == 2
    (feed.directory / "gone.csv").unlink()

    def age(days):
        with psycopg.connect(feed.dsn, autocommit=True) as connection:
            connection.execute("UPDATE agent_watch_arrivals SET seen_at = now() - %s * interval '1 day'", (days,))

    now = datetime.now(timezone.utc)
    age(399)
    assert process.arrivals.purge_completed(now - timedelta(days=30)) == 0
    age(401)
    assert process.arrivals.purge_completed(now - timedelta(days=500)) == 0  # a longer retention period holds
    assert feed.releases(feed.process(), feed.dispatch()) == []  # and one of them is still there

    assert process.arrivals.purge_completed(now - timedelta(days=30)) == 1

    assert feed.releases(feed.process(), feed.dispatch()) == []


def test_many_files_and_a_long_path(feed, tmp_path) -> None:
    deep = tmp_path
    for _ in range(14):
        deep = deep / ("d" * 60)
    if len(str(deep)) > 1000:
        pytest.skip("this system has no paths of that length")
    deep.mkdir(parents=True)
    for number in range(2000):
        (deep / "{:05}.csv".format(number)).write_text("")
    details = {"watch_path": str(deep)}

    assert len(feed.releases(feed.process(), feed.dispatch(**details))) == 2000
    assert feed.releases(feed.process(), feed.dispatch(**details)) == []
