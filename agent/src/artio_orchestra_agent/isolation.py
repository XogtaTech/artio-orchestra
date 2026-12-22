"""What a LOCAL_POD job may see of the Agent that starts it.

A LOCAL_POD job is a process the Agent starts on its own host, as its own
user. File modes (0600 files in 0700 directories) do not separate two
processes of one user, and before this module a job also inherited the
Agent's whole environment: the pentest of 2026-12-21 (finding E-1) had one
job read a concurrent run's vault workload token from the shared credential
root, and the paths of the Agent's own secrets from its environment.

Two controls, applied to every job the local drivers start:

- **An environment allowlist.** A job is given its own environment (what its
  definition, its run parameters and its credential sessions set) on top of
  a short list of the Agent's variables that describe the host rather than
  the Agent: ``PATH``, locale, time zone, the site's egress proxy, the CA
  bundle, the usual Java/Spark/Hadoop homes. Nothing else of the Agent's:
  not its database DSNs, its Kafka credentials, their ``_FILE`` paths or any
  other ``ARTIO_ORCHESTRA_*`` setting. ``ARTIO_ORCHESTRA_JOB_ENV_ALLOWLIST``
  adds names (``NAME`` or a ``PREFIX*``); the Agent's own settings cannot be
  added.

- **A private view of the host, where the kernel allows one.** On Linux
  with bubblewrap (``bwrap``) and unprivileged user namespaces, each job runs
  in its own user, mount, PID and IPC namespaces: the Agent's private roots
  (where per-run credential, token and governance directories and job logs
  are made) are replaced by an empty directory with only this run's own
  entries bound back, the files holding the Agent's secrets read as empty,
  and ``/proc`` shows the job's own processes only (no other job's or the
  Agent's environment). Probed once at startup.

Where that is not available (macOS, a container whose seccomp profile
refuses user namespaces, no ``bwrap``), the Agent warns loudly at startup and
runs LOCAL_POD jobs one at a time, so no two runs' credentials exist at
once. ``ARTIO_ORCHESTRA_LOCAL_ISOLATION=required`` makes it refuse to start
instead. In production, run each job as a Kubernetes pod.

Whatever the isolation, the Agent's own process is closed to its jobs:

- **Non-dumpable.** At startup (and whenever the LOCAL_POD driver is built)
  the Agent calls ``prctl(PR_SET_DUMPABLE, 0)`` on Linux. The kernel then
  owns the Agent's ``/proc/<pid>`` files as root and refuses a same-user
  process its ``environ``, ``mem``, ``maps``, ``fd/*`` and ptrace: an
  unisolated job, running as the Agent's user, cannot read the environment
  the Agent was started with or the files it holds open (pentest round 2,
  E-1 fallback mode). A job's own ``/proc/self`` is unaffected: ``execve``
  makes every job dumpable again. The Agent starts no other long-lived
  process; its one helper, the bubblewrap probe, exits at once.
- **Settings out of the environment.** Once its settings are read into
  memory the Agent removes every ``ARTIO_ORCHESTRA_*`` and ``ARTIO_*_FILE``
  variable from its own ``os.environ``, so nothing it starts can inherit
  them whatever the allowlist. (The copy the kernel placed at exec is what
  ``/proc/<pid>/environ`` shows; non-dumpable is what closes that.)
- **Nothing inherited but stdio.** A job starts in a new session, with
  stdin from ``/dev/null`` and no file descriptor of the Agent's beyond its
  own stdout and stderr pipes.
"""

import ctypes
import logging
import os
import platform
import shutil
import stat
import subprocess
import tempfile
from dataclasses import dataclass
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Dict, Iterable, List, Mapping, MutableMapping, Optional, Sequence, Tuple

LOGGER = logging.getLogger(__name__)

ISOLATION_VARIABLE = "ARTIO_ORCHESTRA_LOCAL_ISOLATION"
ENV_ALLOWLIST_VARIABLE = "ARTIO_ORCHESTRA_JOB_ENV_ALLOWLIST"
PRIVATE_ROOTS_VARIABLE = "ARTIO_ORCHESTRA_LOCAL_PRIVATE_ROOTS"
PRIVATE_DIRECTORY_VARIABLE = "ARTIO_ORCHESTRA_LOCAL_PRIVATE_DIRECTORY"

#: The Agent's variables a job inherits: what describes the host, not the
#: Agent. Names, or a prefix ending in ``*``.
DEFAULT_ENV_ALLOWLIST: Tuple[str, ...] = (
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "LANG", "LANGUAGE", "LC_*", "TZ", "TERM",
    "TMPDIR",
    # The site's egress proxy: the job is handed it anyway (SECURITY.md).
    "HTTPS_PROXY", "HTTP_PROXY", "NO_PROXY", "https_proxy", "http_proxy", "no_proxy",
    "SSL_CERT_FILE", "SSL_CERT_DIR", "REQUESTS_CA_BUNDLE",
    "JAVA_HOME", "SPARK_HOME", "HADOOP_HOME", "HADOOP_CONF_DIR", "HIVE_CONF_DIR",
    "YARN_CONF_DIR", "PYSPARK_PYTHON", "KRB5_CONFIG",
)

#: Never inherited, whatever the allowlist says: the Agent's own settings
#: and the files its secrets are read from.
_NEVER = ("ARTIO_ORCHESTRA_*", "ARTIO_*_FILE")

ISOLATION_MODES = ("auto", "required")


def _matches(name: str, patterns: Iterable[str]) -> bool:
    return any(fnmatchcase(name, pattern) for pattern in patterns)


def parse_allowlist(raw: str) -> Tuple[str, ...]:
    """ARTIO_ORCHESTRA_JOB_ENV_ALLOWLIST: names or ``PREFIX*``, comma- or
    space-separated. A name the Agent never passes on is refused, naming it."""
    entries = tuple(part for part in raw.replace(",", " ").split() if part)
    for entry in entries:
        if not entry.replace("*", "").replace("_", "").isalnum():
            raise ValueError("{} entry {!r} is not a variable name or NAME* prefix".format(
                ENV_ALLOWLIST_VARIABLE, entry))
        if "*" in entry[:-1]:
            raise ValueError("{} entry {!r}: '*' is allowed only at the end".format(
                ENV_ALLOWLIST_VARIABLE, entry))
        probe = entry.rstrip("*") or "X"
        if _matches(probe, _NEVER) or (entry.endswith("*") and _matches(probe + "X", _NEVER)) \
                or (entry.endswith("*") and probe.startswith("ARTIO")):
            raise ValueError(
                "{} entry {!r} would hand jobs the Agent's own settings or secret paths; "
                "pass what a job needs in its definition instead".format(ENV_ALLOWLIST_VARIABLE, entry)
            )
    return entries


def job_environment(
    agent_environment: Mapping[str, str],
    job: Mapping[str, str],
    allowlist: Sequence[str] = DEFAULT_ENV_ALLOWLIST,
) -> Dict[str, str]:
    """The environment a job starts with: the allowed part of the Agent's,
    then the job's own (which wins)."""
    inherited = {
        name: value for name, value in agent_environment.items()
        if _matches(name, allowlist) and not _matches(name, _NEVER)
    }
    return {**inherited, **job}


def agent_secret_files(environment: Mapping[str, str]) -> Tuple[str, ...]:
    """Files the Agent's secrets are read from, named by its environment:
    every ``*_FILE``, ``*_LOCATION`` and ``*_KEY`` value that is an existing
    regular file. Inside the sandbox each reads as empty."""
    found = []
    for name, value in environment.items():
        if not name.endswith(("_FILE", "_LOCATION", "_KEY")) or not value.startswith("/"):
            continue
        try:
            if stat.S_ISREG(os.stat(value).st_mode):
                found.append(os.path.realpath(value))
        except OSError:
            continue
    return tuple(sorted(set(found)))


# <linux/prctl.h>
PR_GET_DUMPABLE = 3
PR_SET_DUMPABLE = 4


def protect_agent_process() -> bool:
    """Mark this process non-dumpable, on Linux: its ``/proc/<pid>`` files
    become root's and a process of the same user (an unisolated LOCAL_POD
    job) can no longer read its environment, memory or open files, or
    ptrace it. True when applied, False off Linux; an error if the kernel
    refuses, so the Agent never runs jobs believing it is protected when it
    is not. Idempotent."""
    if platform.system() != "Linux":
        return False
    libc = ctypes.CDLL(None, use_errno=True)
    libc.prctl.restype = ctypes.c_int
    zero = ctypes.c_ulong(0)
    if libc.prctl(ctypes.c_int(PR_SET_DUMPABLE), zero, zero, zero, zero) != 0:
        error = ctypes.get_errno()
        raise OSError(error, "prctl(PR_SET_DUMPABLE, 0): {}".format(os.strerror(error)))
    if libc.prctl(ctypes.c_int(PR_GET_DUMPABLE), zero, zero, zero, zero) != 0:
        raise OSError("prctl(PR_SET_DUMPABLE, 0) did not take effect")
    return True


def scrub_agent_environment(environment: Optional[MutableMapping[str, str]] = None) -> Tuple[str, ...]:
    """Remove the Agent's own settings and secret paths (every name a job is
    never given: ``ARTIO_ORCHESTRA_*``, ``ARTIO_*_FILE``) from the Agent's
    environment, once they have been read into memory. Returns the names
    removed (never the values)."""
    values = os.environ if environment is None else environment
    removed = tuple(sorted(name for name in values if _matches(name, _NEVER)))
    for name in removed:
        values.pop(name, None)
    return removed


def default_private_directory() -> Path:
    return Path(tempfile.gettempdir()) / "artio-orchestra-private-{}".format(os.getuid())


def ensure_private_directory(path: Path) -> Path:
    """An owner-only directory this user owns, not a symlink: refused when
    something else already holds the name."""
    path = Path(path)
    try:
        os.mkdir(path, 0o700)
    except FileExistsError:
        pass
    info = os.lstat(path)
    if not stat.S_ISDIR(info.st_mode) or info.st_uid != os.getuid():
        raise ValueError("{} is not a directory owned by this user".format(path))
    # nosemgrep: python.lang.security.audit.insecure-file-permissions.insecure-file-permissions -- sets mode 0700 (owner only); the rule flags every os.chmod
    os.chmod(path, 0o700)
    return path


@dataclass(frozen=True)
class Isolation:
    """How this Agent separates LOCAL_POD jobs: ``available`` with the
    bubblewrap binary, or not, with the reason."""

    available: bool
    reason: str
    bwrap: Optional[str] = None
    private_roots: Tuple[str, ...] = ()
    secret_files: Tuple[str, ...] = ()
    allowlist: Tuple[str, ...] = DEFAULT_ENV_ALLOWLIST

    def wrap(self, command: Sequence[str], private_paths: Iterable[str]) -> List[str]:
        """``command`` inside the sandbox, with ``private_paths`` (this run's
        own entries under the private roots) visible; unchanged when
        isolation is not available."""
        if not self.available:
            return list(command)
        arguments = [
            self.bwrap, "--unshare-user", "--unshare-pid", "--unshare-ipc",
            "--dev-bind", "/", "/", "--proc", "/proc",
        ]
        exposed = [os.path.realpath(path) for path in private_paths if path]
        for root in self.private_roots:
            if not os.path.isdir(root):
                continue
            # The root, replaced by an empty tmpfs private to this sandbox:
            # nothing another run (or the Agent) keeps there, now or later,
            # is visible, and nothing made here reaches the host.
            arguments += ["--tmpfs", root]
            for path in exposed:
                if path != root and path.startswith(root.rstrip("/") + "/") and os.path.exists(path):
                    arguments += ["--bind", path, path]
        for secret in self.secret_files:
            arguments += ["--ro-bind", "/dev/null", secret]
        return arguments + ["--", *command]


def _probe(bwrap: str) -> Tuple[bool, str]:
    true = shutil.which("true") or "/bin/true"
    try:
        completed = subprocess.run(  # nosec B603 -- fixed argument list, no shell; bwrap from PATH, probed once at startup
            [bwrap, "--unshare-user", "--unshare-pid", "--unshare-ipc", "--dev-bind", "/", "/",
             "--proc", "/proc", "--", true],
            stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10, check=False,
        )
    except (OSError, subprocess.SubprocessError) as error:
        return False, "bwrap could not be started: {}".format(error)
    if completed.returncode != 0:
        detail = completed.stderr.decode("utf-8", errors="replace").strip().splitlines()
        return False, "bwrap cannot create user namespaces here ({})".format(
            detail[-1] if detail else "exit {}".format(completed.returncode))
    return True, "bubblewrap: per-run user, mount, PID and IPC namespaces"


def detect(
    private_roots: Iterable[Optional[Path]] = (),
    environment: Optional[Mapping[str, str]] = None,
) -> Isolation:
    """Probe for per-run isolation, once, and describe the result."""
    values = os.environ if environment is None else environment
    mode = values.get(ISOLATION_VARIABLE, "auto").strip().lower() or "auto"
    if mode not in ISOLATION_MODES:
        raise ValueError("{} must be one of {}".format(ISOLATION_VARIABLE, ", ".join(ISOLATION_MODES)))
    allowlist = DEFAULT_ENV_ALLOWLIST + parse_allowlist(values.get(ENV_ALLOWLIST_VARIABLE, ""))
    roots = [Path(root) for root in private_roots if root]
    roots += [Path(part) for part in values.get(PRIVATE_ROOTS_VARIABLE, "").replace(",", " ").split() if part]
    resolved = []
    for root in roots:
        if not root.is_absolute():
            raise ValueError("{} entries must be absolute paths: {}".format(PRIVATE_ROOTS_VARIABLE, root))
        resolved.append(os.path.realpath(root))
    # A root inside another is already hidden by it.
    resolved = [
        root for root in set(resolved)
        if not any(other != root and root.startswith(other.rstrip("/") + "/") for other in resolved)
    ]
    secret_files = agent_secret_files(values)
    if platform.system() != "Linux":
        available, reason, bwrap = False, "per-run namespaces need Linux (this is {})".format(platform.system()), None
    else:
        bwrap = shutil.which("bwrap")
        if bwrap is None:
            available, reason = False, "bubblewrap (bwrap) is not installed"
        else:
            available, reason = _probe(bwrap)
    if not available and mode == "required":
        raise ValueError(
            "{}=required but LOCAL_POD jobs cannot be isolated on this host: {}".format(ISOLATION_VARIABLE, reason)
        )
    return Isolation(
        available=available, reason=reason, bwrap=bwrap if available else None,
        private_roots=tuple(sorted(set(resolved))), secret_files=secret_files, allowlist=allowlist,
    )


def unavailable(reason: str = "isolation not configured", allowlist: Sequence[str] = DEFAULT_ENV_ALLOWLIST) -> Isolation:
    return Isolation(available=False, reason=reason, allowlist=tuple(allowlist))


def warn(isolation: Isolation) -> None:
    """Once, at startup: what a LOCAL_POD job can and cannot see here."""
    if isolation.available:
        LOGGER.info(
            "LOCAL_POD jobs run isolated (%s); private roots %s; %d Agent secret file(s) hidden",
            isolation.reason, ", ".join(isolation.private_roots) or "none", len(isolation.secret_files),
        )
        return
    LOGGER.warning(
        "LOCAL_POD JOBS ARE NOT ISOLATED ON THIS HOST: %s. Each job runs as the Agent's own user and "
        "could read another concurrent run's credentials, so the Agent runs LOCAL_POD jobs ONE AT A "
        "TIME. Install bubblewrap and allow unprivileged user namespaces to run them concurrently, "
        "set %s=required to refuse to start without isolation, and in production run each job as a "
        "Kubernetes pod (REMOTE execution).",
        isolation.reason, ISOLATION_VARIABLE,
    )
