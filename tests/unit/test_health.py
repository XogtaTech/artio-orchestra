from pathlib import Path
from concurrent.futures import ThreadPoolExecutor
from threading import Barrier

import pytest

import artio_orchestra_core.health as health
from artio_orchestra_core.health import mark_ready, require_recent


def test_worker_readiness_requires_a_recent_heartbeat(tmp_path: Path) -> None:
    heartbeat = tmp_path / "ready"

    with pytest.raises(RuntimeError, match="unavailable"):
        require_recent(heartbeat, 30, now=100)

    mark_ready(heartbeat, now=80)
    require_recent(heartbeat, 30, now=100)

    with pytest.raises(RuntimeError, match="stale"):
        require_recent(heartbeat, 10, now=100)

    with pytest.raises(RuntimeError, match="stale"):
        require_recent(heartbeat, 30, now=70)


def test_colocated_workers_can_refresh_one_marker_concurrently(
    tmp_path: Path, monkeypatch
) -> None:
    heartbeat = tmp_path / "artio-orchestra-ready"
    barrier = Barrier(2)
    replace = health.os.replace

    def synchronized_replace(source, destination):
        barrier.wait()
        replace(source, destination)

    monkeypatch.setattr(health.os, "replace", synchronized_replace)

    with ThreadPoolExecutor(max_workers=2) as workers:
        list(workers.map(lambda value: mark_ready(heartbeat, now=value), (80, 81)))

    require_recent(heartbeat, 30, now=100)
    assert list(tmp_path.glob("*.tmp")) == []