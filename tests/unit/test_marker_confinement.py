"""Pentest 2026-12-21, finding E-8: a file-watch marker is read only from
the watch directory, never through a symlink, and its keys cannot collide.

The PoC dropped ``feed.ctl -> /etc/artio/control.json`` into a landing folder:
the Agent followed the link and put the outside file's values into the job's
environment. And ``{"run-mode": "a", "run_mode": "b"}`` (or a JSON key given
twice) silently kept one of the values. Either is now refused: the dispatch is
reported SKIPPED with the reason, like an expired watch, and the job does not
start with parameters nobody can vouch for.
"""

import json
import os
from datetime import datetime, timezone
from pathlib import Path

import pytest

from artio_orchestra_agent.local_triggers import (
    LocalConditionEvaluator,
    MarkerRefused,
    WatchExpired,
    marker_parameters,
)
from artio_orchestra_core import TriggerContext, TriggerType


class _Plan:
    def __init__(self, message_id, details):
        self.message_id = message_id
        self.project_id = "p"
        self.job_id = "feed"
        self.trigger_context = TriggerContext(
            trigger_type=TriggerType.FILE_WATCH,
            triggered_at=datetime.now(timezone.utc),
            scheduled_for=None,
            details=details,
        )


def _marker_plan(landing: Path, message_id="m1"):
    return _Plan(message_id, {
        "watch_path": str(landing), "file_pattern": "*.ctl", "event": "arrival", "marker": "json",
    })


def _released_environment(landing: Path):
    evaluator = LocalConditionEvaluator()
    plan = _marker_plan(landing)
    assert evaluator.ready(plan, datetime.now(timezone.utc)) is True
    return evaluator.environment_for(plan)


@pytest.fixture
def landing(tmp_path):
    folder = tmp_path / "landing"
    folder.mkdir()
    return folder


def test_a_symlinked_marker_is_refused_and_the_outside_file_never_read(tmp_path, landing):
    outside = tmp_path / "control.json"
    outside.write_text(json.dumps({"include_dir": "/etc/artio", "mode": "admin"}))
    os.symlink(outside, landing / "feed.ctl")

    evaluator = LocalConditionEvaluator()
    plan = _marker_plan(landing)
    with pytest.raises(MarkerRefused, match="symlink"):
        evaluator.ready(plan, datetime.now(timezone.utc))
    assert issubclass(MarkerRefused, WatchExpired)  # reported SKIPPED, with the reason
    with pytest.raises(ValueError, match="symlink"):
        marker_parameters(str(landing / "feed.ctl"), str(landing))


def test_a_marker_outside_the_watch_directory_is_refused(tmp_path, landing):
    elsewhere = tmp_path / "elsewhere"
    elsewhere.mkdir()
    (elsewhere / "feed.ctl").write_text(json.dumps({"mode": "x"}))

    with pytest.raises(ValueError, match="outside the watch directory"):
        marker_parameters(str(elsewhere / "feed.ctl"), str(landing))
    with pytest.raises(ValueError, match="outside the watch directory"):
        marker_parameters(str(landing / ".." / "elsewhere" / "feed.ctl"), str(landing))


def test_a_marker_whose_names_collide_is_refused(landing):
    (landing / "feed.ctl").write_text(json.dumps({"run-mode": "full", "run_mode": "delta"}))

    with pytest.raises(MarkerRefused, match="RUN_MODE"):
        _released_environment(landing)


def test_a_marker_that_repeats_a_key_is_refused(landing):
    (landing / "feed.ctl").write_text('{"business_date": "2026-09-04", "business_date": "1999-01-01"}')

    with pytest.raises(MarkerRefused, match="business_date"):
        _released_environment(landing)


def test_a_regular_marker_in_the_watch_directory_still_releases_with_its_parameters(landing):
    (landing / "feed.ctl").write_text(json.dumps({"business_date": "2026-09-04", "records": 5}))

    environment = _released_environment(landing)

    assert environment["ARTIO_ORCHESTRA_PARAM_BUSINESS_DATE"] == "2026-09-04"
    assert environment["ARTIO_ORCHESTRA_PARAM_RECORDS"] == "5"
    assert environment["ARTIO_ORCHESTRA_MARKER_FILE"] == str(landing / "feed.ctl")


def test_a_watch_directory_reached_through_a_symlink_still_works(tmp_path, landing):
    # The operator's own path to the landing folder may be a link; only the
    # marker itself must not be one.
    alias = tmp_path / "alias"
    os.symlink(landing, alias)
    (landing / "feed.ctl").write_text(json.dumps({"mode": "full"}))

    assert _released_environment(alias)["ARTIO_ORCHESTRA_PARAM_MODE"] == "full"


def test_the_consumer_reports_a_refused_marker_as_skipped_with_the_reason():
    # The consumer's existing handling of WatchExpired applies: SKIPPED, acknowledged.
    import inspect

    from artio_orchestra_agent import consumer

    assert "except WatchExpired" in inspect.getsource(consumer.WorkConsumer._start_or_wait)
