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
  Agent's environment). The job holds no capability, in its namespaces or
  anywhere else (``--cap-drop ALL``), so it cannot unmount what hides the
  private roots and secret files. Probed once at startup, by running the
  sandbox and checking from inside that every capability set is empty.

  A nested user namespace would give the job capabilities again, over a copy
  of its mounts. bubblewrap 0.8 and later can refuse one
  (``--disable-userns``), and the Agent uses that wherever it works. Where it
  does not (bubblewrap cannot apply it when ``/proc/sys`` is read-only, for
  one; pentest round 5, R5-1), the startup probe proves instead, from inside
  the sandbox, that a nested user namespace cannot regain the job's view:
  either one cannot be made, or in one ``umount`` of the private root and the
  secret file, and a non-recursive bind of their parent, all fail (the kernel
  locks mounts copied into a less privileged namespace). If neither is
  shown, isolation is unavailable. The Agent logs which protection is in
  force.

An Agent running as root (euid 0) never reports isolation as available
(pentest round 4, R4-1). A job sandboxed by root is still root on the host's
files and devices: with every capability dropped it can no longer unmount
its private view, but it owns the raw disks and every root-owned file, so
another run's token is not out of its reach. Such an Agent runs LOCAL_POD
jobs in the capability-dropped sandbox where it works, one at a time, warns
loudly at startup, and refuses to start under
``ARTIO_ORCHESTRA_LOCAL_ISOLATION=required``. The images and the chart run
the Agent as uid 10001.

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
import sys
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


#: Every job's sandbox: its own user, PID and IPC namespaces, and no
#: capability in any of them. Without ``--cap-drop ALL`` a job of a root Agent
#: keeps every capability inside its namespaces and can ``umount -l`` the
#: tmpfs over a private root, or the empty file over a secret (R4-1).
SANDBOX_NAMESPACES = ("--unshare-user", "--unshare-pid", "--unshare-ipc", "--cap-drop", "ALL")

#: bubblewrap 0.8 and later: the job cannot make a nested user namespace,
#: where it would hold capabilities again (over a copy of the mounts it can
#: still not unmount: the kernel locks them together).
DISABLE_USERNS = "--disable-userns"

#: Which protection keeps a nested user namespace from regaining a job's
#: view, as the startup probe established it.
NESTED_USERNS_DISABLED = "bubblewrap refuses nested user namespaces (--disable-userns)"
NESTED_USERNS_REFUSED = (
    "nested user namespaces cannot be created in the sandbox (checked at startup; "
    "--disable-userns could not be applied: {})"
)
NESTED_USERNS_LOCKED = (
    "a nested user namespace cannot unmount or bind around the job's private roots and secret files "
    "(checked at startup: the kernel locks the sandbox's mounts; --disable-userns could not be applied: {})"
)

ROOT_REASON = (
    "the Agent runs as root (euid 0): a job's sandbox drops every capability, but its processes "
    "still own root's files and devices on this host (raw disks included), so runs are not "
    "separated from each other"
)


@dataclass(frozen=True)
class Isolation:
    """How this Agent separates LOCAL_POD jobs: ``available`` (concurrent
    runs cannot see each other), or not, with the reason. ``bwrap`` is set
    whenever jobs run in the capability-dropped sandbox: always when
    ``available``, and for an Agent running as root, whose sandbox does not
    make it ``available``."""

    available: bool
    reason: str
    bwrap: Optional[str] = None
    private_roots: Tuple[str, ...] = ()
    secret_files: Tuple[str, ...] = ()
    allowlist: Tuple[str, ...] = DEFAULT_ENV_ALLOWLIST
    disable_userns: bool = False
    #: What keeps a nested user namespace from regaining the job's view:
    #: one of the ``NESTED_USERNS_*`` descriptions; empty without a sandbox.
    nested_userns: str = ""

    def sandbox(self) -> List[str]:
        """bubblewrap and the namespace and capability options every job,
        and the startup probe, run under."""
        return [self.bwrap or "bwrap", *SANDBOX_NAMESPACES, *([DISABLE_USERNS] if self.disable_userns else [])]

    def wrap(self, command: Sequence[str], private_paths: Iterable[str]) -> List[str]:
        """``command`` inside the sandbox, with ``private_paths`` (this run's
        own entries under the private roots) visible; unchanged when there
        is no sandbox."""
        if not self.bwrap:
            return list(command)
        arguments = self.sandbox() + ["--dev-bind", "/", "/", "--proc", "/proc"]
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


#: Run inside the probe sandbox: exits 0 only when the process holds no
#: capability (effective, permitted, inheritable, ambient, bounding) and
#: cannot gain one by exec.
_CAPABILITY_CHECK = (
    "import sys\n"
    "fields = dict(line.split(':', 1) for line in open('/proc/self/status') if ':' in line)\n"
    "empty = all(int(fields[name].strip(), 16) == 0 for name in "
    "('CapInh', 'CapPrm', 'CapEff', 'CapBnd', 'CapAmb'))\n"
    "sys.exit(0 if empty and fields['NoNewPrivs'].strip() == '1' else 3)\n"
)


def _supports_disable_userns(bwrap: str) -> bool:
    try:
        completed = subprocess.run(  # nosec B603 -- fixed argument list, no shell; bwrap from PATH, probed once at startup
            [bwrap, "--help"], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=10, check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return False
    return DISABLE_USERNS.encode() in completed.stdout


#: Run inside the probe sandbox after the capability check, without
#: ``--disable-userns``: as ``unshare -U -r`` would, make a nested user and
#: mount namespace (holding every capability there), then try to reveal what
#: the sandbox hides: ``umount -l`` the private root and the secret file, and
#: bind their parent directory, non-recursively, over the private root.
#: Prints ``refused`` (no nested namespace) or ``locked`` (every attempt
#: failed) and exits 0; exits 4 when anything was revealed.
_NESTED_USERNS_CHECK = (
    "import ctypes, os, sys\n"
    "root, secret, sentinel = sys.argv[1:4]\n"
    "libc = ctypes.CDLL(None, use_errno=True)\n"
    "CLONE_NEWUSER, CLONE_NEWNS, MNT_DETACH, MS_BIND = 0x10000000, 0x00020000, 2, 4096\n"
    "def hidden():\n"
    "    for path in (os.path.join(root, sentinel), os.path.join(root, os.path.basename(root), sentinel)):\n"
    "        if os.path.exists(path):\n"
    "            return False\n"
    "    for path in (secret, os.path.join(root, os.path.basename(secret))):\n"
    "        try:\n"
    "            if open(path, 'rb').read():\n"
    "                return False\n"
    "        except OSError:\n"
    "            pass\n"
    "    return True\n"
    "if not hidden():\n"
    "    sys.exit(5)\n"
    "uid, gid = os.getuid(), os.getgid()\n"
    "if libc.unshare(CLONE_NEWUSER | CLONE_NEWNS) != 0:\n"
    "    print('refused')\n"
    "    sys.exit(0)\n"
    "for name, text in (('setgroups', 'deny'), ('uid_map', '0 %d 1' % uid), ('gid_map', '0 %d 1' % gid)):\n"
    "    try:\n"
    "        with open('/proc/self/' + name, 'w') as handle:\n"
    "            handle.write(text)\n"
    "    except OSError:\n"
    "        pass\n"
    "revealed = [path for path in (secret, root) if libc.umount2(path.encode(), MNT_DETACH) == 0]\n"
    "for source in {os.path.dirname(root), os.path.dirname(secret)}:\n"
    "    if libc.mount(source.encode(), root.encode(), None, MS_BIND, None) == 0:\n"
    "        revealed.append(source)\n"
    "        break\n"
    "if revealed or not hidden():\n"
    "    sys.exit(4)\n"
    "print('locked')\n"
)


def _run_sandbox(bwrap: str, disable_userns: bool, extra: Sequence[str], script: str,
                 arguments: Sequence[str] = ()) -> "subprocess.CompletedProcess[bytes]":
    sandbox = Isolation(available=True, reason="probe", bwrap=bwrap, disable_userns=disable_userns).sandbox()
    return subprocess.run(  # nosec B603 -- fixed argument list, no shell; bwrap from PATH, probed once at startup
        sandbox + ["--dev-bind", "/", "/", "--proc", "/proc", *extra, "--", sys.executable, "-c", script,
                   *arguments],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=10, check=False,
    )


def _last_line(completed: "subprocess.CompletedProcess[bytes]") -> str:
    detail = completed.stderr.decode("utf-8", errors="replace").strip().splitlines()
    return detail[-1] if detail else "exit {}".format(completed.returncode)


def _capability_check(bwrap: str, disable_userns: bool) -> Tuple[Optional[bool], str]:
    """(True, "") when the sandbox runs and holds no capability; (False,
    reason) when it runs but holds one; (None, what bubblewrap said) when it
    does not run."""
    try:
        completed = _run_sandbox(bwrap, disable_userns, (), _CAPABILITY_CHECK)
    except (OSError, subprocess.SubprocessError) as error:
        return None, "bwrap could not be started: {}".format(error)
    if completed.returncode == 3:
        return False, "a job in the bubblewrap sandbox still holds capabilities"
    if completed.returncode != 0:
        return None, _last_line(completed)
    return True, ""


def _nested_userns_check(bwrap: str, why: str) -> Tuple[bool, str]:
    """Without ``--disable-userns``: prove, in a sandbox shaped like a job's
    (a private root hidden by a tmpfs, a secret file by an empty one), that
    a nested user namespace cannot reveal either. (True, protection) or
    (False, reason)."""
    with tempfile.TemporaryDirectory(prefix="artio-orchestra-userns-probe-") as directory:
        root = os.path.join(os.path.realpath(directory), "private")
        secret = os.path.join(os.path.realpath(directory), "secret")
        sentinel = "visible-only-outside-the-sandbox"
        os.mkdir(root, 0o700)
        Path(root, sentinel).write_text("x")
        Path(secret).write_text("x")
        try:
            completed = _run_sandbox(
                bwrap, False, ["--tmpfs", root, "--ro-bind", "/dev/null", secret], _NESTED_USERNS_CHECK,
                [root, secret, sentinel],
            )
        except (OSError, subprocess.SubprocessError) as error:
            return False, "the nested user namespace check could not run: {}".format(error)
    outcome = completed.stdout.decode("utf-8", errors="replace").strip()
    if completed.returncode == 0 and outcome == "refused":
        return True, NESTED_USERNS_REFUSED.format(why)
    if completed.returncode == 0 and outcome == "locked":
        return True, NESTED_USERNS_LOCKED.format(why)
    if completed.returncode == 4:
        return False, ("--disable-userns could not be applied ({}) and a nested user namespace in the "
                       "sandbox revealed a hidden path".format(why))
    return False, ("--disable-userns could not be applied ({}) and the nested user namespace check "
                   "failed ({})".format(why, _last_line(completed)))


def _probe(bwrap: str) -> Tuple[bool, str, bool, str]:
    """Run the job sandbox and check, from inside it, that it holds no
    capability and that a nested user namespace cannot regain the job's
    view. Returns (works, reason, whether ``--disable-userns`` is used, the
    nested user namespace protection)."""
    why = "bubblewrap before 0.8 has no --disable-userns"
    if _supports_disable_userns(bwrap):
        works, reason = _capability_check(bwrap, disable_userns=True)
        if works:
            return True, "bubblewrap: per-run user, mount, PID and IPC namespaces, no capabilities", True, \
                NESTED_USERNS_DISABLED
        if works is False:
            return False, reason, False, ""
        # R5-1: bubblewrap has --disable-userns but cannot apply it here
        # (it sets user.max_user_namespaces in the sandbox, which a
        # read-only /proc/sys refuses). Try the sandbox without it.
        why = reason
    works, reason = _capability_check(bwrap, disable_userns=False)
    if works is None:
        return False, "bwrap cannot create user namespaces here ({})".format(reason), False, ""
    if not works:
        return False, reason, False, ""
    proven, protection = _nested_userns_check(bwrap, why)
    if not proven:
        return False, protection, False, ""
    return True, "bubblewrap: per-run user, mount, PID and IPC namespaces, no capabilities", False, protection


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
    disable_userns, nested_userns = False, ""
    if platform.system() != "Linux":
        available, reason, bwrap = False, "per-run namespaces need Linux (this is {})".format(platform.system()), None
    else:
        bwrap = shutil.which("bwrap")
        if bwrap is None:
            available, reason = False, "bubblewrap (bwrap) is not installed"
        else:
            available, reason, disable_userns, nested_userns = _probe(bwrap)
    sandboxed = available
    if available and os.geteuid() == 0:
        # R4-1: the sandbox still runs, but it does not separate runs.
        available, reason = False, ROOT_REASON
    if not available and mode == "required":
        raise ValueError(
            "{}=required but LOCAL_POD jobs cannot be isolated on this host: {}".format(ISOLATION_VARIABLE, reason)
        )
    return Isolation(
        available=available, reason=reason, bwrap=bwrap if sandboxed else None,
        private_roots=tuple(sorted(set(resolved))), secret_files=secret_files, allowlist=allowlist,
        disable_userns=disable_userns if sandboxed else False,
        nested_userns=nested_userns if sandboxed else "",
    )


def unavailable(reason: str = "isolation not configured", allowlist: Sequence[str] = DEFAULT_ENV_ALLOWLIST) -> Isolation:
    return Isolation(available=False, reason=reason, allowlist=tuple(allowlist))


def warn(isolation: Isolation) -> None:
    """Once, at startup: what a LOCAL_POD job can and cannot see here."""
    if isolation.bwrap:
        LOGGER.info("LOCAL_POD sandbox, nested user namespaces: %s", isolation.nested_userns or "not checked")
    if isolation.available:
        LOGGER.info(
            "LOCAL_POD jobs run isolated (%s); private roots %s; %d Agent secret file(s) hidden",
            isolation.reason, ", ".join(isolation.private_roots) or "none", len(isolation.secret_files),
        )
        return
    if isolation.bwrap:
        LOGGER.warning(
            "LOCAL_POD JOBS ARE NOT ISOLATED: %s. Each job runs in a sandbox with every capability "
            "dropped, so it cannot unmount the private roots or the Agent's secret files, but it is "
            "still root on this host's files and devices, so the Agent runs LOCAL_POD jobs ONE AT A "
            "TIME. Run the Agent as a non-root user (the images and the chart use uid 10001) to run them "
            "isolated and concurrently; %s=required refuses to start as root.",
            isolation.reason, ISOLATION_VARIABLE,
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
