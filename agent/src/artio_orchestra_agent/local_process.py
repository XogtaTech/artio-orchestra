"""A LOCAL_POD job's processes: whether they are gone, and how another Agent
process recognises them.

A job is started in a process group of its own. A run is over when the group
is, not when its first process is: what that one started can still be
committing. A process that leaves the group (``setsid``) is out of sight
here; nothing the Agent starts does so by itself.

The first process is written to the execution journal as the job starts. An
Agent process that later finds the dispatch without its end looks for it: a
number alone would not do, because the system gives it to another process in
time, so the process's own start time is kept with it.
"""

import json
import os
import signal
import subprocess
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Iterable, List, Optional

_PROC = Path("/proc")
_POLL_SECONDS = 0.05


def group_exists(group: int) -> bool:
    """Whether a process of the group still runs. One that has ended and was
    not reaped yet (a zombie) does nothing more and does not count."""
    if not (_PROC / "self" / "stat").exists():
        try:
            os.killpg(group, 0)
        except ProcessLookupError:
            return False
        except PermissionError:
            pass
        listed = _ps("-A", "-o", "pgid=,stat=")
        return listed is None or any(
            fields[0] == str(group) and not fields[1].startswith("Z")
            for fields in (line.split() for line in listed.splitlines()) if len(fields) == 2)
    for entry in _PROC.iterdir():
        if entry.name.isdigit():
            fields = _stat(int(entry.name))
            if fields is not None and int(fields[2]) == group and fields[0] not in ("Z", "X"):
                return True
    return False


def signal_group(group: int, number: int) -> None:
    try:
        os.killpg(group, number)
    except (ProcessLookupError, PermissionError):
        pass  # gone, or (on macOS) only its zombie is left


def end_groups(processes: Iterable["subprocess.Popen[bytes]"], grace_seconds: float = 5.0) -> List[int]:
    """End the processes' groups, together: SIGTERM, and SIGKILL for what is
    left after the grace. Returns the groups that still run even so."""
    left = {process.pid: process for process in processes}
    for number, seconds in ((signal.SIGTERM, grace_seconds), (signal.SIGKILL, 5.0)):
        for group in left:
            signal_group(group, number)
        deadline = time.monotonic() + seconds
        while left:
            for group, process in list(left.items()):
                process.poll()  # reaps it
                if process.returncode is not None and not group_exists(group):
                    del left[group]
            if time.monotonic() >= deadline:
                break
            if left:
                time.sleep(_POLL_SECONDS)
    return list(left)


@dataclass(frozen=True)
class JobProcess:
    """A job's first process, as the journal keeps it."""

    pid: int
    #: Empty when that could not be seen.
    started: str
    host: str
    #: The boot and the process namespace the number belongs to.
    space: str
    #: When it was started, by this host's clock.
    at: float = 0.0

    @staticmethod
    def of(pid: int) -> "JobProcess":
        return JobProcess(pid, _started(pid) or "", _host(), _space(), time.time())

    def to_text(self) -> str:
        return json.dumps(asdict(self), sort_keys=True)

    @staticmethod
    def from_text(text: Optional[str]) -> Optional["JobProcess"]:
        try:
            return JobProcess(**json.loads(text or ""))
        except (TypeError, ValueError):
            return None

    def runs(self) -> Optional[bool]:
        """Whether the job still runs; None where that cannot be seen from
        here: on another host, or in another container."""
        if (self.host, self.space) != (_host(), _space()):
            return None
        started = _started(self.pid)
        if self.started and started is not None and started != self.started:
            return False  # the number is another process's by now
        # A number is not given out again while a group has it.
        return group_exists(self.pid)

    def end(self) -> bool:
        """End a job that an earlier Agent process left; True once it is gone."""
        for number, seconds in ((signal.SIGTERM, 5.0), (signal.SIGKILL, 5.0)):
            if not self.runs():
                break
            signal_group(self.pid, number)
            deadline = time.monotonic() + seconds
            while self.runs() and time.monotonic() < deadline:
                time.sleep(_POLL_SECONDS)
        return not self.runs()

    def __str__(self) -> str:
        return "process {} on {}".format(self.pid, self.host)


def _host() -> str:
    return os.uname().nodename


def _space() -> str:
    try:
        return "{} {}".format(
            (_PROC / "sys/kernel/random/boot_id").read_text().strip(), os.readlink(_PROC / "self/ns/pid"))
    except OSError:
        return ""


def _stat(pid: int) -> Optional[List[str]]:
    """/proc/<pid>/stat from its third field on: state, parent, group, ..."""
    try:
        return (_PROC / str(pid) / "stat").read_text().rpartition(")")[2].split()
    except OSError:
        return None


def _started(pid: int) -> Optional[str]:
    if (_PROC / "self" / "stat").exists():
        fields = _stat(pid)
        return fields[19] if fields is not None else None
    return (_ps("-o", "lstart=", "-p", str(pid)) or "").strip() or None


def _ps(*arguments: str) -> Optional[str]:
    try:
        return subprocess.run(  # nosec B603 B607 -- fixed options and a number, no shell
            ["ps", *arguments], capture_output=True, text=True, timeout=10, check=False,
            # It writes a start time for its reader: an Agent with another
            # language or time zone, or after the clocks went forward, would
            # not know its own job again.
            env={**os.environ, "LC_ALL": "C", "TZ": "UTC"}).stdout
    except (OSError, subprocess.SubprocessError):
        return None
