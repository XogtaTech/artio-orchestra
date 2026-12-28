from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace

import pytest

from artio_orchestra_agent import LocalConditionEvaluator, LocalResourceLease, LocalResourceManager
from artio_orchestra_core import CapacityClass, RuntimeResources, TriggerContext, TriggerType


NOW = datetime(2026, 7, 28, 19, 0, tzinfo=timezone.utc)


def plan(path: Path, event: str = "arrival", **details):
    values = {
        "watch_path": str(path),
        "file_pattern": "*.ready",
        "event": event,
        "min_size": "2",
        "stable_for": "30",
        "timeout": "300",
        **{key: str(value) for key, value in details.items()},
    }
    return SimpleNamespace(
        message_id="message-1",
        trigger_context=TriggerContext(
            trigger_type=TriggerType.FILE_WATCH,
            triggered_at=NOW,
            details=values,
        ),
        resources=RuntimeResources(),
    )


def test_arrival_requires_minimum_size_and_stability(tmp_path) -> None:
    evaluator = LocalConditionEvaluator()
    candidate = tmp_path / "ledger.ready"
    candidate.write_bytes(b"x")
    execution_plan = plan(tmp_path)

    assert not evaluator.ready(execution_plan, NOW)
    candidate.write_bytes(b"ready")
    assert not evaluator.ready(execution_plan, NOW + timedelta(seconds=10))
    assert not evaluator.ready(execution_plan, NOW + timedelta(seconds=39))
    assert evaluator.ready(execution_plan, NOW + timedelta(seconds=40))


def test_modify_waits_for_change_and_delete_waits_for_absence(tmp_path) -> None:
    candidate = tmp_path / "ledger.ready"
    candidate.write_bytes(b"initial")
    modify = LocalConditionEvaluator()
    modify_plan = plan(tmp_path, event="modify", stable_for=5)

    assert not modify.ready(modify_plan, NOW)
    # Another size as well: two writes within one tick of a file system's clock have one time.
    candidate.write_bytes(b"changed since")
    assert not modify.ready(modify_plan, NOW + timedelta(seconds=1))
    assert modify.ready(modify_plan, NOW + timedelta(seconds=6))

    delete = LocalConditionEvaluator()
    delete_plan = plan(tmp_path, event="delete")
    assert not delete.ready(delete_plan, NOW)
    candidate.unlink()
    assert delete.ready(delete_plan, NOW + timedelta(seconds=1))


def test_file_watch_times_out_without_matching_file(tmp_path) -> None:
    evaluator = LocalConditionEvaluator()
    execution_plan = plan(tmp_path, timeout=10)

    assert not evaluator.ready(execution_plan, NOW)
    with pytest.raises(TimeoutError, match="timed out"):
        evaluator.ready(execution_plan, NOW + timedelta(seconds=10))


def test_local_resource_leases_enforce_capacity_and_release() -> None:
    manager = LocalResourceManager({"gpu-pool": 2})
    execution_plan = SimpleNamespace(
        resources=RuntimeResources(pool="gpu-pool", amount=2)
    )

    lease = manager.acquire(execution_plan)

    assert lease is not None
    assert manager.acquire(execution_plan) is None
    manager.release(lease)
    assert manager.acquire(execution_plan) is not None


def test_spot_first_falls_back_only_when_spot_capacity_is_unavailable() -> None:
    manager = LocalResourceManager({"spot": 1, "on-demand": 1})
    resources = RuntimeResources(
        pool="spot",
        amount=1,
        capacity_class=CapacityClass.SPOT_FIRST,
        fallback_pool="on-demand",
    )
    execution_plan = SimpleNamespace(resources=resources)

    spot = manager.acquire(execution_plan)
    fallback = manager.acquire(execution_plan)

    assert spot == LocalResourceLease("spot", 1)
    assert fallback == LocalResourceLease("on-demand", 1)
    assert manager.acquire(execution_plan) is None


def test_spot_first_requires_distinct_primary_and_fallback_pools() -> None:
    with pytest.raises(ValueError, match="require pool and fallback_pool"):
        RuntimeResources(capacity_class=CapacityClass.SPOT_FIRST)
    with pytest.raises(ValueError, match="must differ"):
        RuntimeResources(
            pool="spot",
            capacity_class=CapacityClass.SPOT_FIRST,
            fallback_pool="spot",
        )


def retry_of(failed, message_id="retry"):
    details = {**failed.trigger_context.details, "action_type": "RERUN", "origin_correlation_id": failed.message_id}
    return SimpleNamespace(**{
        **vars(failed), "message_id": message_id,
        "trigger_context": SimpleNamespace(trigger_type=TriggerType.FILE_WATCH, details=details)})


def test_a_retry_runs_on_the_file_that_released_the_failed_attempt(tmp_path) -> None:
    evaluator, failed = LocalConditionEvaluator(), plan(tmp_path, min_size=0, stable_for=0)
    (tmp_path / "feed-1.ready").write_text("1")
    assert evaluator.ready(failed, NOW)
    (tmp_path / "feed-2.ready").write_text("2")  # the next feed is another run's
    retry = retry_of(failed)
    assert evaluator.ready(retry, NOW)
    assert evaluator.released_files(retry) == evaluator.released_files(failed) == (str(tmp_path / "feed-1.ready"),)

    # Another Agent process has not released anything yet: what is here is it.
    elsewhere = LocalConditionEvaluator()
    assert elsewhere.ready(retry, NOW)
    # Unless a run of its own has taken the file.
    with pytest.raises(ValueError, match="no longer"):
        elsewhere.ready(retry_of(plan(tmp_path, min_size=0, stable_for=0), "another"), NOW)


def test_a_retry_does_not_wait_for_another_file(tmp_path) -> None:
    evaluator, failed = LocalConditionEvaluator(), plan(tmp_path, min_size=0, stable_for=0)
    feed = tmp_path / "feed-1.ready"
    feed.write_text("1")
    assert evaluator.ready(failed, NOW)
    feed.unlink()
    with pytest.raises(ValueError, match="no longer in"):
        evaluator.ready(retry_of(failed), NOW)
