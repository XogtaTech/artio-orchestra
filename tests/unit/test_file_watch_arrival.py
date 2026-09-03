from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import MappingProxyType

import pytest

from raaga_core import TriggerContext, TriggerType
from raaga_agent.local_triggers import LocalConditionEvaluator, WatchExpired
from raaga_master.scheduler import scheduled_trigger_type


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
    assert env["RAAGA_WATCH_FILES"] == str(landing / "card_txn_2026-09-01.dat")
    assert env["RAAGA_WATCH_PATTERN"] == "card_txn_*.dat"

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
