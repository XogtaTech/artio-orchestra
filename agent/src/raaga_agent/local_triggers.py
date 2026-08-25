from dataclasses import dataclass
from datetime import datetime
from fnmatch import fnmatch
from pathlib import Path
from threading import Lock
from typing import Dict, Optional, Tuple

from raaga_core import CapacityClass, TriggerType

from raaga_agent.generic_dag import ExecutionPlan


@dataclass(frozen=True)
class _WatchState:
    first_checked_at: datetime
    signature: Tuple[Tuple[str, int, int], ...]
    stable_since: datetime
    changed: bool


class LocalConditionEvaluator:
    def __init__(self) -> None:
        self._watches: Dict[str, _WatchState] = {}

    def ready(self, plan: ExecutionPlan, at: datetime) -> bool:
        if plan.trigger_context.trigger_type is not TriggerType.FILE_WATCH:
            return True
        details = plan.trigger_context.details
        watch_path = Path(self._required(details, "watch_path"))
        pattern = self._required(details, "file_pattern")
        event = details.get("event", "arrival").lower()
        min_size = int(details.get("min_size", "0"))
        stable_for = int(details.get("stable_for", "0"))
        timeout = int(details.get("timeout", "0"))
        if event not in {"arrival", "modify", "delete"}:
            raise ValueError("unsupported file-watch event: {}".format(event))
        signature = self._signature(watch_path, pattern, min_size)
        current = self._watches.get(plan.message_id)
        if current is None:
            current = _WatchState(at, signature, at, False)
            self._watches[plan.message_id] = current
        elif current.signature != signature:
            current = _WatchState(current.first_checked_at, signature, at, True)
            self._watches[plan.message_id] = current
        if timeout and (at - current.first_checked_at).total_seconds() >= timeout:
            raise TimeoutError("local file watch timed out")
        if event == "delete":
            return not signature
        if not signature:
            return False
        if event == "modify" and not current.changed:
            return False
        return (at - current.stable_since).total_seconds() >= stable_for

    @staticmethod
    def _signature(path: Path, pattern: str, min_size: int) -> Tuple[Tuple[str, int, int], ...]:
        if not path.exists() or not path.is_dir():
            return ()
        matches = []
        for candidate in path.iterdir():
            if candidate.is_file() and fnmatch(candidate.name, pattern):
                stat = candidate.stat()
                if stat.st_size >= min_size:
                    matches.append((candidate.name, stat.st_size, stat.st_mtime_ns))
        return tuple(sorted(matches))

    @staticmethod
    def _required(details, name: str) -> str:
        value = details.get(name)
        if not value:
            raise ValueError("file-watch {} is required".format(name))
        return value


@dataclass(frozen=True)
class LocalResourceLease:
    pool: Optional[str]
    amount: int


class LocalResourceManager:
    def __init__(self, capacities: Optional[Dict[str, int]] = None) -> None:
        self._capacities = dict(capacities or {})
        self._in_use: Dict[str, int] = {}
        self._lock = Lock()

    def acquire(self, plan: ExecutionPlan) -> Optional[LocalResourceLease]:
        pools = [plan.resources.pool]
        if plan.resources.capacity_class is CapacityClass.SPOT_FIRST:
            pools.append(plan.resources.fallback_pool)
        amount = plan.resources.amount
        with self._lock:
            for pool in pools:
                if pool is None or pool not in self._capacities:
                    if len(pools) == 1:
                        return LocalResourceLease(None, 0)
                    continue
                in_use = self._in_use.get(pool, 0)
                if in_use + amount <= self._capacities[pool]:
                    self._in_use[pool] = in_use + amount
                    return LocalResourceLease(pool, amount)
        return None

    def release(self, lease: LocalResourceLease) -> None:
        if lease.pool is None:
            return
        with self._lock:
            remaining = self._in_use.get(lease.pool, 0) - lease.amount
            if remaining < 0:
                raise ValueError("local resource lease released more than acquired")
            self._in_use[lease.pool] = remaining
