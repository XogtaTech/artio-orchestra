import os
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pytest

from artio_orchestra_core import TriggerContext, TriggerType
from artio_orchestra_agent.local_triggers import LocalConditionEvaluator, WatchExpired
from artio_orchestra_master.scheduler import scheduled_trigger_type


class _Plan:
    def __init__(self, message_id, details, project_id="p", job_id="feed"):
        self.message_id = message_id
        self.project_id = project_id
        self.job_id = job_id
        self.trigger_context = TriggerContext(
            trigger_type=TriggerType.FILE_WATCH,
            triggered_at=datetime.now(timezone.utc),
            scheduled_for=None,
            details=details,
        )


def _details(landing: Path, **extra):
    d = {"watch_path": str(landing), "file_pattern": "card_txn_*.dat", "event": "arrival"}
    d.update({k: str(v) for k, v in extra.items()})
    return d


def test_arrival_releases_once_per_file_and_hands_the_file_to_the_job(tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    ev = LocalConditionEvaluator()
    t0 = datetime.now(timezone.utc)
    first = _Plan("m1", _details(landing))
    assert ev.ready(first, t0) is False  # nothing there yet

    (landing / "card_txn_2026-09-01.dat").write_bytes(b"day one")
    assert ev.ready(first, t0 + timedelta(seconds=1)) is True
    env = ev.environment_for(first)
    assert env["ARTIO_ORCHESTRA_WATCH_FILES"] == str(landing / "card_txn_2026-09-01.dat")
    assert env["ARTIO_ORCHESTRA_WATCH_PATTERN"] == "card_txn_*.dat"

    # The next dispatch of the same job is not released by the same file.
    second = _Plan("m2", _details(landing))
    assert ev.ready(second, t0 + timedelta(seconds=2)) is False
    (landing / "card_txn_2026-09-02.dat").write_bytes(b"day two")
    assert ev.ready(second, t0 + timedelta(seconds=3)) is True
    assert ev.released_files(second) == (str(landing / "card_txn_2026-09-02.dat"),)


def test_expired_watch_is_skipped_not_failed(tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    ev = LocalConditionEvaluator()
    t0 = datetime.now(timezone.utc)
    plan = _Plan("m1", _details(landing, timeout=30))
    assert ev.ready(plan, t0) is False
    with pytest.raises(WatchExpired):
        ev.ready(plan, t0 + timedelta(seconds=31))


def test_a_watch_is_the_trigger_even_with_a_dependency():
    class Scheduled:
        local_trigger_details = {"watch_path": "/landing", "file_pattern": "*.dat"}
        time_trigger = None
        dependencies = ["estate-phase-3"]
        event_triggers = ()
        global_resource = None

    assert scheduled_trigger_type(Scheduled()) is TriggerType.FILE_WATCH


def test_two_waiting_dispatches_do_not_skip_each_other_forever():
    """Regression: with two watchers of one job held at the Agent, each
    reported the other as a duplicate on every cycle, the cycle returned
    before polling the bus, and no other dispatch was ever taken."""
    from types import SimpleNamespace
    from artio_orchestra_agent.consumer import WorkConsumer

    class Consumer:
        def __init__(self):
            self._waiting = {"m1": (SimpleNamespace(envelope=SimpleNamespace(project_id="p", message_id="m1"), job_id="feed"), None)}

        _elsewhere = frozenset()
        _already_watching = WorkConsumer._already_watching

    c = Consumer()
    same_job_new = SimpleNamespace(envelope=SimpleNamespace(project_id="p", message_id="m2"), job_id="feed")
    assert c._already_watching(same_job_new) == "m1"
    already_waiting = SimpleNamespace(envelope=SimpleNamespace(project_id="p", message_id="m1"), job_id="feed")
    assert c._already_watching(already_waiting) is None


def test_a_json_marker_releases_the_run_with_its_contents_as_parameters(tmp_path):
    from artio_orchestra_agent.local_triggers import marker_parameters
    landing = tmp_path / "landing"
    landing.mkdir()
    (landing / "card_txn_2026-09-04.dat").write_bytes(b"data")
    marker = landing / "card_txn_2026-09-04.ctl"
    marker.write_text('{"data_file": "card_txn_2026-09-04.dat", "business_date": "2026-09-04", "records": 500000, "final": true, "nested": {"x": 1}}')
    assert marker_parameters(str(marker)) == {
        "ARTIO_ORCHESTRA_PARAM_DATA_FILE": "card_txn_2026-09-04.dat",
        "ARTIO_ORCHESTRA_PARAM_BUSINESS_DATE": "2026-09-04",
        "ARTIO_ORCHESTRA_PARAM_RECORDS": "500000",
        "ARTIO_ORCHESTRA_PARAM_FINAL": "true",
    }
    ev = LocalConditionEvaluator()
    t0 = datetime.now(timezone.utc)
    details = {"watch_path": str(landing), "file_pattern": "card_txn_*.ctl", "event": "arrival", "marker": "json"}
    plan = _Plan("m1", details)
    assert ev.ready(plan, t0) is True
    env = ev.environment_for(plan)
    assert env["ARTIO_ORCHESTRA_MARKER_FILE"] == str(marker)
    assert env["ARTIO_ORCHESTRA_PARAM_DATA_FILE"] == "card_txn_2026-09-04.dat"
    assert env["ARTIO_ORCHESTRA_WATCH_FILES"] == str(marker)   # the data file did not match the pattern; the marker did


def test_a_used_marker_is_renamed_after_success_and_no_longer_matches(tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    (landing / "card_txn_2026-09-05.dat").write_bytes(b"data")
    marker = landing / "card_txn_2026-09-05.ctl"
    marker.write_text('{"data_file": "card_txn_2026-09-05.dat"}')
    ev = LocalConditionEvaluator()
    t0 = datetime.now(timezone.utc)
    details = {"watch_path": str(landing), "file_pattern": "card_txn_*.ctl", "event": "arrival", "marker": "json"}
    plan = _Plan("m1", details)
    assert ev.ready(plan, t0) is True
    assert ev.consumed(plan) == (str(landing / "card_txn_2026-09-05.ctl.used"),)
    assert not marker.exists()
    assert (landing / "card_txn_2026-09-05.dat").exists()      # the data is the job's business, not the watch's
    assert ev.consumed(plan) == ()                             # once
    # A watch on the data file itself never renames the data.
    ev2 = LocalConditionEvaluator()
    plan2 = _Plan("m2", _details(landing))
    assert ev2.ready(plan2, t0) is True
    assert ev2.consumed(plan2) == ()
    assert (landing / "card_txn_2026-09-05.dat").exists()
    # A marker the job already archived is simply gone.
    ev3 = LocalConditionEvaluator()
    (landing / "card_txn_2026-09-06.ctl").write_text("{}")
    plan3 = _Plan("m3", details)
    assert ev3.ready(plan3, t0) is True
    (landing / "card_txn_2026-09-06.ctl").unlink()
    assert ev3.consumed(plan3) == ()


def test_a_file_that_comes_between_a_failed_run_and_its_retry_is_the_next_runs(tmp_path):
    details = {"watch_path": str(tmp_path), "file_pattern": "*.csv"}
    ev, now = LocalConditionEvaluator(), datetime.now(timezone.utc)
    failed = _Plan("m1", details)
    (tmp_path / "day1.csv").write_text("1")
    assert ev.ready(failed, now)
    (tmp_path / "day2.csv").write_text("2")
    retry = _Plan("m2", {**details, "action_type": "RERUN", "origin_correlation_id": "m1"})
    assert ev.ready(retry, now)
    assert ev.released_files(retry) == (str(tmp_path / "day1.csv"),)

    following = _Plan("m3", details)
    assert ev.ready(following, now)

    assert ev.released_files(following) == (str(tmp_path / "day2.csv"),)
    assert not ev.ready(_Plan("m4", details), now)  # each once


@pytest.mark.parametrize("restarted", (False, True))
def test_of_control_files_that_are_there_together_each_gets_a_run_of_its_own(tmp_path, restarted):
    """As after a weekend or an outage. A run has the parameters of one."""
    details = {"watch_path": str(tmp_path), "file_pattern": "*.ctl", "marker": "json"}
    now = datetime.now(timezone.utc)
    for name, day, age in (("b.ctl", 1, 30), ("c.ctl", 2, 20), ("a.ctl", 3, 10)):  # not in the order of their names
        path = tmp_path / name
        path.write_text('{{"business_date": "2026-12-0{}"}}'.format(day))
        os.utime(path, (now.timestamp() - age,) * 2)
    ev, days = LocalConditionEvaluator(), []
    for number in range(3):
        plan = _Plan("m{}".format(number), details)
        if number == 1:  # one that fails, and is retried
            assert ev.ready(plan, now)
            ev = LocalConditionEvaluator() if restarted else ev
            plan = _Plan("retry", {**details, "action_type": "RERUN", "origin_correlation_id": "m1"})
        assert ev.ready(plan, now)
        days.append(ev.environment_for(plan)["ARTIO_ORCHESTRA_PARAM_BUSINESS_DATE"])
        assert len(ev.consumed(plan)) == 1

    assert days == ["2026-12-01", "2026-12-02", "2026-12-03"]
    assert sorted(path.name for path in tmp_path.iterdir()) == ["a.ctl.used", "b.ctl.used", "c.ctl.used"]
