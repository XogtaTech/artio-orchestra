import json
import logging
import os
import stat
from dataclasses import dataclass
from datetime import datetime
from fnmatch import fnmatch
from pathlib import Path
from threading import Lock
from typing import Dict, Optional, Tuple

from artio_orchestra_core import CapacityClass, TriggerType

from artio_orchestra_agent.generic_dag import ExecutionPlan

LOGGER = logging.getLogger(__name__)

#: The largest control file read for parameters. A marker is a handful of
#: names and values; anything bigger is not one.
MAX_MARKER_BYTES = 1024 * 1024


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


class MarkerRefused(WatchExpired):
    """The control file that would release the run cannot be trusted for its
    parameters: it is a symlink, it is not a regular file directly in the
    watch directory, or two of its keys name the same parameter.

    Reported like an expired watch (SKIPPED, with this message): the job does
    not start with parameters read from somewhere else, or with one of two
    conflicting values picked silently."""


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
        # (project_id, job_id) -> the files still there that a run was released on
        self._baseline: Dict[Tuple[str, str], Tuple[Tuple[str, int, int], ...]] = {}
        # message_id -> the files that released it, as absolute paths
        self._released: Dict[str, Tuple[str, ...]] = {}
        # message_id -> the parameters its control file gave, read at release
        self._marker_parameters: Dict[str, Dict[str, str]] = {}

    def ready(self, plan: ExecutionPlan, at: datetime) -> bool:
        if plan.trigger_context.trigger_type is not TriggerType.FILE_WATCH:
            return True
        if plan.message_id in self._released:
            return True  # released before, and could not be started then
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
        if details.get("action_type") == "RERUN":
            return self._retry_ready(plan, watch_path, event, signature)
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
            released = _one_control_file(plan, new)
        else:
            released = signature
        self._release(plan, watch_path, signature, tuple(str(watch_path / name) for name, _, _ in released))
        return True

    def _retry_ready(self, plan: ExecutionPlan, watch_path: Path, event: str, signature) -> bool:
        """A retry does not wait for a file: it runs on the one that released
        the attempt that failed, which that attempt left where it was."""
        released = self._released.get(plan.trigger_context.details.get("origin_correlation_id", ""))
        if released is None:
            # Another Agent process had it. The files here are the ones, unless
            # a run of this process has taken them since.
            seen = self._baseline.get((getattr(plan, "project_id", ""), getattr(plan, "job_id", "")), ())
            new = tuple(entry for entry in signature if entry not in seen)
            released = tuple(str(watch_path / entry[0]) for entry in _one_control_file(plan, new))
        if event != "delete" and (not released or not all(Path(path).is_file() for path in released)):
            raise ValueError("the file that released the failed attempt is no longer in {}".format(watch_path))
        self._release(plan, watch_path, signature, released)
        return True

    def _release(self, plan: ExecutionPlan, watch_path: Path, signature, released_paths: Tuple[str, ...]) -> None:
        details = plan.trigger_context.details
        if _is_marker_watch(details) and released_paths:
            # Read now, before the run is released: a marker that cannot be
            # trusted stops the release rather than the run starting without
            # (or with the wrong) parameters.
            try:
                parameters = marker_parameters(released_paths[0], str(watch_path))
            except ValueError as error:
                self._watches.pop(plan.message_id, None)
                raise MarkerRefused(
                    "control file {} refused: {}".format(released_paths[0], error)
                ) from None
            self._marker_parameters[plan.message_id] = parameters
        # Only what this run has, and what others had: a file that has come
        # since the failed attempt, or a second control file, is the next one's.
        key = (getattr(plan, "project_id", ""), getattr(plan, "job_id", ""))
        seen = self._baseline.get(key, ())
        self._baseline[key] = tuple(
            entry for entry in signature if entry in seen or str(watch_path / entry[0]) in released_paths)
        self._released[plan.message_id] = released_paths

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
        if released and _is_marker_watch(details):
            marker = released[0]
            env["ARTIO_ORCHESTRA_MARKER_FILE"] = marker
            parameters = self._marker_parameters.get(plan.message_id)
            if parameters is None:
                parameters = marker_parameters(marker, details.get("watch_path", ""))
            env.update(parameters)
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
        self._marker_parameters.pop(plan.message_id, None)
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


def _one_control_file(plan: ExecutionPlan, files):
    """A run has the parameters of one control file. Of several that are
    there together it gets the oldest, and each of the others a run of its own."""
    if len(files) < 2 or not _is_marker_watch(plan.trigger_context.details):
        return files
    LOGGER.warning("%d control files are there for job %s: this run takes the oldest, and each of the others waits "
                   "for the next dispatch", len(files), getattr(plan, "job_id", ""))
    return (min(files, key=lambda entry: (entry[2], entry[0])),)


def _is_marker_watch(details) -> bool:
    return str(details.get("marker", "")).lower() in ("json", "true", "1", "yes")


def _refuse_duplicate_keys(pairs):
    seen = {}
    for key, value in pairs:
        if key in seen:
            raise ValueError("key {!r} appears more than once".format(key))
        seen[key] = value
    return seen


def marker_parameters(path: str, watch_directory: str = "") -> Dict[str, str]:
    """Run parameters from a JSON control file: its top-level scalars.

    Nested objects and lists are left out — a parameter is a name and a
    value. A file that is not JSON contributes nothing rather than failing
    the release: the job still runs, with the marker's path.

    What is refused (ValueError, naming why): a marker that is a symlink, or
    not a regular file, or not directly inside ``watch_directory`` (when
    given) — the marker's values go into the job's environment, so they are
    read only from the folder the job watches, never through a link to a
    file somewhere else; and a marker in which two keys name the same
    parameter, either the same key twice or two spellings that normalise to
    one name (``run-mode`` and ``run_mode``), since keeping one of them
    silently is choosing the run's input for it."""
    if watch_directory:
        parent = os.path.realpath(os.path.dirname(os.path.abspath(path)))
        if parent != os.path.realpath(watch_directory):
            raise ValueError("{} is outside the watch directory {}".format(path, watch_directory))
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0) | getattr(os, "O_NONBLOCK", 0)
    try:
        descriptor = os.open(path, flags)
    except OSError as error:
        if os.path.islink(path):
            raise ValueError("{} is a symlink; a control file is read only as a regular file".format(path)) \
                from None
        if not os.path.exists(path):
            return {}
        raise ValueError("{} cannot be read: {}".format(path, error.strerror)) from None
    try:
        info = os.fstat(descriptor)
        if not stat.S_ISREG(info.st_mode):
            raise ValueError("{} is not a regular file".format(path))
        if info.st_size > MAX_MARKER_BYTES:
            raise ValueError("{} is larger than {} bytes".format(path, MAX_MARKER_BYTES))
        with os.fdopen(descriptor, "rb") as handle:
            descriptor = -1
            raw = handle.read(MAX_MARKER_BYTES + 1)
    finally:
        if descriptor >= 0:
            os.close(descriptor)
    try:
        document = json.loads(raw.decode("utf-8"), object_pairs_hook=_refuse_duplicate_keys)
    except ValueError as error:
        if "appears more than once" in str(error):
            raise
        return {}
    if not isinstance(document, dict):
        return {}
    out: Dict[str, str] = {}
    sources: Dict[str, str] = {}
    for key, value in document.items():
        if isinstance(value, bool):
            value = "true" if value else "false"
        if isinstance(value, (str, int, float)):
            name = "ARTIO_ORCHESTRA_PARAM_" + "".join(ch if ch.isalnum() else "_" for ch in str(key)).upper()
            if name in out:
                raise ValueError("keys {!r} and {!r} both become {}".format(sources[name], key, name))
            sources[name] = key
            out[name] = str(value)
    return out
