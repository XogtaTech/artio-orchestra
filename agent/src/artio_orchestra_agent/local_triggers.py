from dataclasses import dataclass
from datetime import datetime
from fnmatch import fnmatch
from pathlib import Path
from threading import Lock
from typing import Dict, Optional, Tuple

from artio_orchestra_core import CapacityClass, TriggerType

from artio_orchestra_agent.generic_dag import ExecutionPlan


@dataclass(frozen=True)
class _WatchState:
    first_checked_at: datetime
    signature: Tuple[Tuple[str, int, int], ...]
    stable_since: datetime
    changed: bool


class WatchExpired(TimeoutError):
    """The watch's timeout passed with no file to release it.

    Not a failure: nothing was attempted. The consumer reports it as SKIPPED
    with this message, so a feed that did not arrive is visible as exactly
    that, and the next dispatch watches again."""


class LocalConditionEvaluator:
    """Holds a dispatched job until its local condition is met.

    For a file watch, "arrival" means a file the job has not run for yet:
    the evaluator remembers, per job, the files it released a run on, and a
    later dispatch of the same job is released only by a file that was not
    among them. Files already present when a job is first watched count as
    arrivals — an agent restart must not lose a feed that landed while it
    was down — and the run itself is the guard against ingesting a file
    twice. The files that released a run are kept so the consumer can hand
    them to the job in its environment."""

    def __init__(self) -> None:
        self._watches: Dict[str, _WatchState] = {}
        # (project_id, job_id) -> the signature a run was last released on
        self._baseline: Dict[Tuple[str, str], Tuple[Tuple[str, int, int], ...]] = {}
        # message_id -> the files that released it, as absolute paths
        self._released: Dict[str, Tuple[str, ...]] = {}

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
            raise WatchExpired(
                "local file watch timed out: no file matching {} arrived in {} within {}s".format(
                    pattern, watch_path, timeout
                )
            )
        if event == "delete":
            return not signature
        if not signature:
            return False
        if event == "modify" and not current.changed:
            return False
        if (at - current.stable_since).total_seconds() < stable_for:
            return False
        key = (getattr(plan, "project_id", ""), getattr(plan, "job_id", ""))
        if event == "arrival":
            seen = set(self._baseline.get(key, ()))
            new = tuple(entry for entry in signature if entry not in seen)
            if not new:
                return False
            released = new
        else:
            released = signature
        self._baseline[key] = signature
        self._released[plan.message_id] = tuple(str(watch_path / name) for name, _, _ in released)
        return True

    def released_files(self, plan: ExecutionPlan) -> Tuple[str, ...]:
        """The files that released this dispatch, for the job's environment."""
        return self._released.get(plan.message_id, ())

    def environment_for(self, plan: ExecutionPlan) -> Dict[str, str]:
        """What a released job learns about the event: where it watched, for
        what, which files arrived — and, when the file that released it is a
        control file, what it says.

        In practice a feed is a data file followed by a marker (.ctl, .json,
        .done) whose arrival means "complete, run"; the marker often carries
        what the run needs: the data file's name, the business date, a record
        count, a digest, a mode. A watch whose pattern names the marker gets
        those as run parameters: every top-level string, number or boolean in
        a JSON marker becomes ARTIO_ORCHESTRA_PARAM_<NAME>, and the marker's own path is
        ARTIO_ORCHESTRA_MARKER_FILE. A marker that is not JSON is passed by path only.
        """
        if plan.trigger_context.trigger_type is not TriggerType.FILE_WATCH:
            return {}
        details = plan.trigger_context.details
        released = self.released_files(plan)
        env = {
            "ARTIO_ORCHESTRA_WATCH_PATH": details.get("watch_path", ""),
            "ARTIO_ORCHESTRA_WATCH_PATTERN": details.get("file_pattern", ""),
            "ARTIO_ORCHESTRA_WATCH_FILES": ",".join(released),
        }
        if released and details.get("marker", "").lower() in ("json", "true", "1", "yes"):
            marker = released[0]
            env["ARTIO_ORCHESTRA_MARKER_FILE"] = marker
            env.update(marker_parameters(marker))
        return env

    def consumed(self, plan: ExecutionPlan) -> Tuple[str, ...]:
        """Mark the control file that released a run as used, once the run
        has succeeded: ``card_txn_2026-09-05.ctl`` becomes
        ``card_txn_2026-09-05.ctl.used``, beside the data it described.

        A sender's marker is the event; renaming it is the record that the
        event was taken, readable from the landing folder itself, and it no
        longer matches the watch. A job that archived the marker itself
        (artio-run with ``archive_to``) has already moved it, and nothing is
        renamed. A failed run leaves the marker as it was, so the operator
        can see what was not taken and a restarted Agent will release it
        again. Only watches that declared ``marker`` are treated this way; a
        watch on a data file leaves the data alone.
        """
        if plan.trigger_context.trigger_type is not TriggerType.FILE_WATCH:
            return ()
        details = plan.trigger_context.details
        if not str(details.get("marker", "")).strip():
            return ()
        renamed = []
        for released in self._released.pop(plan.message_id, ()):
            path = Path(released)
            if not path.exists():
                continue
            target = path.with_name(path.name + ".used")
            path.rename(target)
            renamed.append(str(target))
        return tuple(renamed)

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


def marker_parameters(path: str) -> Dict[str, str]:
    """Run parameters from a JSON control file: its top-level scalars.

    Nested objects and lists are left out — a parameter is a name and a
    value. A file that is not JSON contributes nothing rather than failing
    the release: the job still runs, with the marker's path."""
    import json

    try:
        with open(path, "r", encoding="utf-8") as handle:
            document = json.load(handle)
    except (OSError, ValueError):
        return {}
    if not isinstance(document, dict):
        return {}
    out: Dict[str, str] = {}
    for key, value in document.items():
        if isinstance(value, bool):
            value = "true" if value else "false"
        if isinstance(value, (str, int, float)):
            name = "".join(ch if ch.isalnum() else "_" for ch in str(key)).upper()
            out["ARTIO_ORCHESTRA_PARAM_" + name] = str(value)
    return out
