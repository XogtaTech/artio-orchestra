import json
import logging
import os
import stat
from dataclasses import dataclass, replace
from datetime import datetime, timedelta
from fnmatch import fnmatch
from pathlib import Path
from threading import Lock
from typing import Dict, List, Optional, Set, Tuple

from artio_orchestra_core import CapacityClass, TriggerType

from artio_orchestra_agent.generic_dag import ExecutionPlan
from artio_orchestra_agent.governance import is_governed, is_repeatable
from artio_orchestra_agent.watch_arrivals import Arrival, Watch, WatchArrivals, kept_path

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


class WatchUndecided(Exception):
    """Files that were in the directory before the Agent kept what it has run
    for: whether they were loaded is for a person to say."""

    def __init__(self, watch_path: Path, paths: List[str]) -> None:
        names = [Path(path).name for path in paths]
        super().__init__(
            "{} file(s) were in {} before this version of the Agent first looked there, and it is not known whether "
            "they were loaded: {}{}. Nothing was run. Touch those that are to be loaded: that releases the next "
            "run".format(len(names), watch_path, ", ".join(names[:20]), ", ..." if len(names) > 20 else ""))


def _job(plan: ExecutionPlan) -> Tuple[str, str]:
    return getattr(plan, "project_id", ""), getattr(plan, "job_id", "")


def _oldest_first(signature):
    return sorted(signature, key=lambda entry: (entry[2], entry[0]))


def _watch(plan: ExecutionPlan) -> Watch:
    attributes = getattr(plan, "extra_attributes", b"")
    return Watch(
        getattr(plan, "project_id", ""), getattr(plan, "job_id", ""), plan.message_id,
        asks=is_governed(attributes) and not is_repeatable(attributes))


def _arrivals(watch_path: Path, signature) -> List[Arrival]:
    return [Arrival(str(watch_path / name), size, modified) for name, size, modified in signature]


class LocalConditionEvaluator:
    """Holds a dispatched job until its local condition is met.

    For a file watch, "arrival" means a file the job has not run for yet:
    the evaluator remembers, per job, the files it released a run on, and a
    later dispatch of the same job is released only by a file that was not
    among them. Files already present when a job is first watched count as
    arrivals — an agent restart must not lose a feed that landed while it
    was down. With a journal (``arrivals``) that holds across processes: a
    file releases one run, whichever of them looks. The files that released a
    run are kept so the consumer can hand them to the job in its
    environment."""

    def __init__(self, arrivals: Optional[WatchArrivals] = None) -> None:
        #: What the files have released, in the journal: memory alone forgets
        #: it at every start, and is another in each replica.
        self.arrivals = arrivals
        self._watches: Dict[str, _WatchState] = {}
        # message_id -> files that the journal has for another dispatch
        self._others: Dict[str, Set[Tuple[str, int, int]]] = {}
        # (project_id, job_id) -> the files that released a run and are still
        # there, for a watch without a journal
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
        if event == "arrival" and self.arrivals is not None:
            undecided = self.arrivals.undecided(_watch(plan), _arrivals(watch_path, signature))
            if undecided:
                raise WatchUndecided(watch_path, undecided)
        # The file is looked at first: it can have come while nobody looked.
        released = self._what_releases(plan, event, signature, current, at, stable_for, watch_path)
        if released is None:
            if timeout and (at - current.first_checked_at).total_seconds() >= timeout:
                self._others.pop(plan.message_id, None)
                raise WatchExpired(
                    "local file watch timed out: no file matching {} arrived in {} within {}s{}".format(
                        pattern, watch_path, timeout,
                        "; the {} there released a run before".format(len(signature))
                        if signature and event == "arrival" and not stable_for else "",
                    )
                )
            return False
        if event != "delete":
            self._release(plan, watch_path, signature, tuple(str(watch_path / name) for name, _, _ in released))
        return True

    def paused(self, seconds: float) -> None:
        """Nobody looked for so long: no watch's time limit counts it."""
        for message_id, watch in self._watches.items():
            self._watches[message_id] = replace(
                watch, first_checked_at=watch.first_checked_at + timedelta(seconds=seconds))

    def _what_releases(self, plan: ExecutionPlan, event: str, signature, current: _WatchState, at: datetime,
                       stable_for: int, watch_path: Path):
        """The files that release the dispatch now; None when nothing does."""
        if event == "delete":
            return None if signature else ()
        if not signature:
            return None
        if event == "modify" and not current.changed:
            return None
        if (at - current.stable_since).total_seconds() < stable_for:
            return None
        if event != "arrival":
            return signature
        return self._new(plan, watch_path, signature) or None

    @property
    def _journal(self) -> Optional[WatchArrivals]:
        return self.arrivals if self.arrivals is not None and self.arrivals.kept else None

    def _new(self, plan: ExecutionPlan, watch_path: Path, signature):
        """The files that release this dispatch, and no other. Of control
        files it is one, the oldest: a run has the parameters of one."""
        journal, single = self._journal, _is_marker_watch(plan.trigger_context.details)
        if journal is None:
            seen = self._baseline.get(_job(plan), ())
            new = tuple(entry for entry in signature if entry not in seen)
            return self._oldest(plan, new) if single else new
        others = self._others.setdefault(plan.message_id, set())
        candidates = tuple(entry for entry in signature if entry not in others)
        if not candidates:
            return ()
        watch = _watch(plan)
        if not single:
            taken = {each.path for each in journal.take(watch, _arrivals(watch_path, candidates))}
            mine = tuple(entry for entry in candidates if str(watch_path / entry[0]) in taken)
            others.update(set(candidates) - set(mine))
            return mine
        had = {(each.path, each.size, each.modified_ns) for each in journal.that_released(watch, plan.message_id)}
        for entry in _oldest_first(candidates):
            [arrival] = _arrivals(watch_path, (entry,))
            if (arrival.kept_path, arrival.size, arrival.modified_ns) in had:
                return (entry,)  # it was released by this one before, elsewhere
        for entry in _oldest_first(candidates):
            if journal.take(watch, _arrivals(watch_path, (entry,))):
                return self._oldest(plan, tuple(each for each in candidates if each == entry or each not in others))
            others.add(entry)
        return ()

    @staticmethod
    def _oldest(plan: ExecutionPlan, files):
        """Of control files that are there together a run gets the oldest,
        and each of the others a run of its own."""
        if len(files) > 1:
            LOGGER.warning("%d control files are there for job %s: this run takes the oldest, and each of the others "
                           "waits for the next dispatch", len(files), _job(plan)[1])
        return tuple(_oldest_first(files)[:1])

    def _retry_ready(self, plan: ExecutionPlan, watch_path: Path, event: str, signature) -> bool:
        """A retry does not wait for a file: it runs on the one that released
        the attempt that failed, which that attempt left where it was."""
        origin, journal = plan.trigger_context.details.get("origin_correlation_id", ""), self._journal
        missing = ValueError("the file that released the failed attempt is no longer in {}".format(watch_path))
        kept = journal.that_released(_watch(plan), origin) if journal is not None and event == "arrival" else []
        if kept:
            released = self._as_they_are(plan, watch_path, kept, missing)
        else:
            released = self._released.get(origin)
            if released is None:
                # From before the journal had it. The files here are the ones,
                # unless a run has taken them since.
                entries = signature if event != "arrival" else self._new(plan, watch_path, signature)
                released = tuple(str(watch_path / entry[0]) for entry in entries)
        if event != "delete" and (not released or not all(Path(path).is_file() for path in released)):
            raise missing
        self._release(plan, watch_path, signature, released)
        return True

    def _as_they_are(self, plan: ExecutionPlan, watch_path: Path, kept: List[Arrival], missing: ValueError):
        """The failed attempt's files, as they are now. One that was written
        again since is another arrival: the retry loads it, so it is the
        retry's, unless another run has it."""
        here = {kept_path(str(path)): path for path in watch_path.iterdir()} if watch_path.is_dir() else {}
        paths = []
        for arrival in kept:
            path = here.get(arrival.path)
            if path is None or not path.is_file():
                raise missing
            now = path.stat()
            present = Arrival(str(path), now.st_size, now.st_mtime_ns)
            if (present.size, present.modified_ns) != (arrival.size, arrival.modified_ns) and not self.arrivals.take(
                _watch(plan), [present]
            ):
                raise ValueError("the file that released the failed attempt, {}, was written again since, and "
                                 "released another run".format(present.kept_path))
            paths.append(str(path))
        return tuple(paths)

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
                if self.arrivals is not None:
                    self.arrivals.give_back(_watch(plan))
                raise MarkerRefused(
                    "control file {} refused: {}".format(released_paths[0], error)
                ) from None
            self._marker_parameters[plan.message_id] = parameters
        if self._journal is None:
            # Only what this one runs on, and what others did: a file that has
            # come since belongs to the next.
            seen = self._baseline.get(_job(plan), ())
            self._baseline[_job(plan)] = tuple(
                entry for entry in signature if entry in seen or str(watch_path / entry[0]) in released_paths)
        self._others.pop(plan.message_id, None)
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
        can see what was not taken; it releases no other run unless it is
        touched. Only watches that declared ``marker`` are treated this way; a
        watch on a data file leaves the data alone.
        """
        if plan.trigger_context.trigger_type is not TriggerType.FILE_WATCH:
            return ()
        details = plan.trigger_context.details
        if not _is_marker_watch(details):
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


def _is_marker_watch(details) -> bool:
    """Whether the files are control files: with any ``marker`` but a no. The
    same answer decides that a run gets one of them, and that it is renamed."""
    return str(details.get("marker", "")).strip().lower() not in ("", "false", "0", "no")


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
