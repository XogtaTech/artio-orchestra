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
