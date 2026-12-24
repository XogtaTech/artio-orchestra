"""Pentest 2026-12-21, finding E-1: a LOCAL_POD job cannot read another
run's credentials or the Agent's secrets.

The PoC job, running as the Agent's user, read a concurrent run's vault
workload token out of the shared 0700 credential root, and found the paths
of the Agent's own secrets (its database DSN file, its Kafka password file)
in the environment it inherited whole.

What is tested here:

- everywhere: a job's environment is the job's own plus an allowlist of the
  Agent's host variables, never the Agent's settings or secrets;
- everywhere: where jobs cannot be isolated, the Agent runs LOCAL_POD jobs one
  at a time and says so loudly at startup (or refuses to start, if told to);
- on Linux with bubblewrap and user namespaces (CI sets
  ARTIO_ORCHESTRA_TEST_REQUIRE_ISOLATION=1, so there it must run): a job in
  its own namespaces cannot list or read another run's token directory, sees
  the Agent's secret files as empty, and sees no other process's
  environment in /proc.
"""

import json
import logging
import os
import platform
import signal
import sys
import tempfile
import time
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from artio_orchestra_agent import GenericDagInterpreter, InterruptibleLocalCommandDriver, LocalCommandDriver
from artio_orchestra_agent import isolation as isolation_module
from artio_orchestra_agent.isolation import (
    DEFAULT_ENV_ALLOWLIST,
    Isolation,
    ENV_ALLOWLIST_VARIABLE,
    ISOLATION_VARIABLE,
    detect,
    ensure_private_directory,
    parse_allowlist,
    unavailable,
    warn,
)
from artio_orchestra_core import (
    Envelope,
    ExecutionMode,
    LaunchSpec,
    MessageType,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)

NOW = datetime(2026, 12, 21, tzinfo=timezone.utc)

AGENT_SECRETS = {
    "ARTIO_ORCHESTRA_BUS_DATABASE": "postgresql://agent:agent-dsn-secret@db/bus",
    "ARTIO_ORCHESTRA_JOURNAL_DATABASE_FILE": "/var/run/artio-orchestra/secrets/journal/dsn",
    "ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE": "/var/run/artio-orchestra/kafka/password",
    "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_DIRECTORY": "/var/run/artio-orchestra/runtime-credentials/cloud",
    "AWS_SECRET_ACCESS_KEY": "agent-aws-secret",
    "ARTIO_CUSTODY_TOKEN_FILE": "/var/run/artio/custody-token",
}


def plan(command, environment=None, private_paths=()):
    work = WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=str(uuid4()), message_type=MessageType.WORK_DISPATCH,
            timestamp=NOW, source="master", target="agent-a", project_id="finance", tenant_id="xogta",
        ),
        child_airflow_ref="finance-child", environment="production", job_id="ledger", job_type="batch",
        timeout_seconds=60,
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON, target_environment_ref="prod", execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:1", command=list(command), env=dict(environment or {}),
            runtime_identity_ref="irsa:finance-runner",
        ),
        trigger_context=TriggerContext(trigger_type=TriggerType.TIME, triggered_at=NOW),
    )
    return replace(GenericDagInterpreter().interpret(work), private_paths=tuple(private_paths))


def python(code):
    return [sys.executable, "-c", code]


DUMP_ENVIRONMENT = "import json, os; print(json.dumps(dict(os.environ)))"


def _finish(driver, execution_plan, seconds=30):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        result = driver.advance(execution_plan)
        if result is not None:
            return result
        time.sleep(0.05)
    raise AssertionError("job did not finish")


# ── the environment allowlist, everywhere ────────────────────────────────────

@pytest.fixture
def agent_environment(monkeypatch):
    for name, value in AGENT_SECRETS.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("HTTPS_PROXY", "http://proxy.example:3128")
    monkeypatch.setenv("LC_ALL", "C.UTF-8")


def _assert_scrubbed(environment):
    for name in AGENT_SECRETS:
        assert name not in environment, name
    dumped = json.dumps(environment)
    assert "agent-dsn-secret" not in dumped and "agent-aws-secret" not in dumped
    # What describes the host is still there, and the job's own wins.
    assert environment["PATH"] == os.environ["PATH"]
    assert environment["HTTPS_PROXY"] == "http://proxy.example:3128"
    assert environment["LC_ALL"] == "C.UTF-8"
    assert environment["MODE"] == "job"
    assert "ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64" in environment


def test_a_job_inherits_none_of_the_agents_settings_or_secrets(agent_environment):
    result = LocalCommandDriver().execute(plan(python(DUMP_ENVIRONMENT), {"MODE": "job"}))

    assert result.exit_code == 0, result.error
    _assert_scrubbed(json.loads(result.outputs["stdout"]))


def test_the_interruptible_driver_scrubs_the_environment_too(agent_environment):
    driver = InterruptibleLocalCommandDriver()
    execution_plan = plan(python(DUMP_ENVIRONMENT), {"MODE": "job"})

    result = _finish(driver, execution_plan)

    assert result.exit_code == 0, result.error
    _assert_scrubbed(json.loads(result.outputs["stdout"]))


def test_the_allowlist_takes_more_names_but_never_the_agents_own(agent_environment, monkeypatch):
    assert parse_allowlist("SITE_REGION, VENDOR_*") == ("SITE_REGION", "VENDOR_*")
    for refused in ("ARTIO_ORCHESTRA_BUS_DATABASE", "ARTIO_ORCHESTRA_*", "ARTIO_*", "ARTIO_CUSTODY_TOKEN_FILE"):
        with pytest.raises(ValueError, match=ENV_ALLOWLIST_VARIABLE):
            parse_allowlist(refused)

    monkeypatch.setenv("VENDOR_HOME", "/opt/vendor")
    isolation = detect(environment={**os.environ, ENV_ALLOWLIST_VARIABLE: "VENDOR_*"})
    driver = LocalCommandDriver(isolation=isolation)
    environment = json.loads(driver.execute(plan(python(DUMP_ENVIRONMENT), {"MODE": "job"})).outputs["stdout"])

    assert environment["VENDOR_HOME"] == "/opt/vendor"
    _assert_scrubbed(environment)


def test_the_default_allowlist_names_no_agent_setting():
    assert not any(entry.startswith("ARTIO") for entry in DEFAULT_ENV_ALLOWLIST)


# ── no isolation: one at a time, loudly ──────────────────────────────────────

def test_without_isolation_local_pod_jobs_run_one_at_a_time(tmp_path):
    driver = InterruptibleLocalCommandDriver(isolation=unavailable("test: no namespaces"))
    started = tmp_path / "second-started"
    first = plan(python("import time; time.sleep(30)"))
    second = plan(python("open({!r}, 'w').write('x')".format(str(started))))

    assert driver.advance(first) is None
    assert driver.advance(second) is None
    time.sleep(0.5)
    assert not started.exists(), "the second job started while the first was running"

    driver.cancel(first.message_id)
    driver.advance(first)
    result = _finish(driver, second)
    assert result.exit_code == 0
    assert started.exists()


def test_startup_warns_loudly_when_jobs_cannot_be_isolated(caplog):
    with caplog.at_level(logging.WARNING, logger="artio_orchestra_agent.isolation"):
        warn(unavailable("test: no namespaces"))

    assert "NOT ISOLATED" in caplog.text and "ONE AT A TIME" in caplog.text
    assert "test: no namespaces" in caplog.text and ISOLATION_VARIABLE in caplog.text


def test_required_isolation_refuses_to_start_where_it_is_unavailable(monkeypatch):
    monkeypatch.setattr(isolation_module.platform, "system", lambda: "Darwin")

    assert detect(environment={}).available is False
    with pytest.raises(ValueError, match=ISOLATION_VARIABLE):
        detect(environment={ISOLATION_VARIABLE: "required"})
    with pytest.raises(ValueError, match=ISOLATION_VARIABLE):
        detect(environment={ISOLATION_VARIABLE: "sometimes"})


def test_the_agent_probes_isolation_once_and_passes_it_to_its_driver(tmp_path, monkeypatch):
    from artio_orchestra_agent.app import local_driver_for

    driver = local_driver_for(log_directory=tmp_path / "logs", private_directory=tmp_path / "private",
                              credential_directory=None, environment=dict(os.environ))

    assert str((tmp_path / "private").resolve()) in driver.isolation.private_roots or not driver.isolation.available
    assert (tmp_path / "private").stat().st_mode & 0o777 == 0o700


# ── isolation, on Linux ──────────────────────────────────────────────────────

def _isolation_or_skip(roots, environment):
    found = detect(private_roots=roots, environment=environment)
    if found.available:
        return found
    if os.environ.get("ARTIO_ORCHESTRA_TEST_REQUIRE_ISOLATION") == "1":
        pytest.fail("per-run isolation is required here but unavailable: " + found.reason)
    pytest.skip("per-run isolation is unavailable on this host ({}); CI runs this on Linux "
                "with bubblewrap".format(found.reason))


PROBE = r"""
import json, os, sys
root, other_token, own_token, secret_file = sys.argv[1:5]
report = {"listing": sorted(os.listdir(root))}
for name, path in (("other", other_token), ("own", own_token), ("secret", secret_file)):
    try:
        report[name] = open(path).read()
    except OSError as error:
        report[name] = "ERROR " + type(error).__name__
leaks = []
for pid in os.listdir("/proc"):
    if pid.isdigit():
        try:
            text = open("/proc/%s/environ" % pid, "rb").read().decode("utf-8", "replace")
        except OSError:
            continue
        if "agent-dsn-secret" in text or other_token in text:
            leaks.append(pid)
report["proc_leaks"] = leaks
report["pids"] = sorted(int(pid) for pid in os.listdir("/proc") if pid.isdigit())
report["environment"] = dict(os.environ)
print(json.dumps(report))
"""


@pytest.mark.skipif(platform.system() != "Linux", reason="per-run user namespaces need Linux; on macOS the "
                    "Agent runs LOCAL_POD jobs one at a time (tested above)")
def test_an_isolated_job_cannot_read_another_runs_token_or_the_agents_secrets(tmp_path, monkeypatch):
    root = ensure_private_directory(tmp_path / "private")
    secret_file = tmp_path / "kafka-password"
    secret_file.write_text("agent-kafka-secret")
    monkeypatch.setenv("ARTIO_ORCHESTRA_BUS_DATABASE", AGENT_SECRETS["ARTIO_ORCHESTRA_BUS_DATABASE"])
    monkeypatch.setenv("ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE", str(secret_file))
    isolation = _isolation_or_skip([root], dict(os.environ))
    driver = InterruptibleLocalCommandDriver(isolation=isolation)

    def token_directory(token):
        directory = Path(tempfile.mkdtemp(prefix="artio-orchestra-workload-", dir=root))
        (directory / "token").write_text(token)
        return directory

    other = token_directory("token-of-run-A")
    own = token_directory("token-of-run-B")
    running = plan(python("import time; time.sleep(30)"),
                   {"ARTIO_REVEAL_TOKEN_FILE": str(other / "token")}, private_paths=(str(other),))
    probing = plan(python(PROBE) + [str(root), str(other / "token"), str(own / "token"), str(secret_file)],
                   {"ARTIO_REVEAL_TOKEN_FILE": str(own / "token")}, private_paths=(str(own),))
    try:
        assert driver.advance(running) is None  # run A holds its token...
        result = _finish(driver, probing)       # ...while run B looks for it
    finally:
        driver.cancel(running.message_id)

    assert result.exit_code == 0, result.error
    report = json.loads(result.outputs["stdout"])
    assert report["own"] == "token-of-run-B"
    assert report["other"].startswith("ERROR"), report["other"]
    assert report["listing"] == [own.name]
    assert report["secret"] in ("", ) or report["secret"].startswith("ERROR")
    assert report["proc_leaks"] == []
    assert "ARTIO_ORCHESTRA_BUS_DATABASE" not in report["environment"]
    assert "ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE" not in report["environment"]
    # Its own PID namespace: the Agent and run A are not there at all.
    assert max(report["pids"]) < 100


@pytest.mark.skipif(platform.system() != "Linux", reason="per-run user namespaces need Linux")
def test_isolated_jobs_run_concurrently(tmp_path):
    isolation = _isolation_or_skip([ensure_private_directory(tmp_path / "private")], dict(os.environ))
    driver = InterruptibleLocalCommandDriver(isolation=isolation)
    started = tmp_path / "second-started"
    first = plan(python("import time; time.sleep(30)"))
    second = plan(python("open({!r}, 'w').write('x')".format(str(started))))
    try:
        assert driver.advance(first) is None
        result = _finish(driver, second)
    finally:
        driver.cancel(first.message_id)

    assert result.exit_code == 0 and started.exists()


@pytest.mark.skipif(platform.system() != "Linux", reason="per-run user namespaces need Linux")
def test_an_isolated_job_appends_to_its_own_log_and_sees_no_other(tmp_path):
    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / "earlier-run.log").write_text("another run's output")
    driver = InterruptibleLocalCommandDriver(
        log_directory=logs, isolation=_isolation_or_skip([logs], dict(os.environ)))
    execution_plan = plan(python(
        "import os; path = os.environ['ARTIO_ORCHESTRA_JOB_LOG_FILE']; "
        "open(path, 'a').write('structured line\\n'); "
        "print(sorted(os.listdir(os.path.dirname(path))))"))

    result = _finish(driver, execution_plan)

    assert result.exit_code == 0, result.error
    own = "{}.log".format(execution_plan.message_id)
    assert result.outputs["stdout"].strip() == repr([own])
    assert "structured line" in (logs / own).read_text()


# ── a root Agent (pentest round 4, R4-1) ─────────────────────────────────────
#
# bubblewrap keeps every capability for a job whose uid in the sandbox is 0,
# which it is when the Agent runs as root. Such a job could `umount -l` the
# tmpfs over its private root and the empty file over the Agent's secret, and
# read another run's token and the secret (executed by the reviewer).

def test_the_sandbox_drops_every_capability():
    sandboxed = Isolation(available=True, reason="test", bwrap="/usr/bin/bwrap")
    command = sandboxed.wrap(["job", "--flag"], ())

    assert command[0] == "/usr/bin/bwrap"
    options = command[:command.index("--")]
    assert any(options[i:i + 2] == ["--cap-drop", "ALL"] for i in range(len(options) - 1)), options
    assert command[command.index("--") + 1:] == ["job", "--flag"]
    assert "--disable-userns" not in options
    assert "--disable-userns" in replace(sandboxed, disable_userns=True).wrap(["job"], ())
    # A root Agent's sandbox is not isolation, but its jobs still run in it.
    root = Isolation(available=False, reason=isolation_module.ROOT_REASON, bwrap="/usr/bin/bwrap")
    assert root.wrap(["job"], ())[:6] == ["/usr/bin/bwrap", "--unshare-user", "--unshare-pid",
                                          "--unshare-ipc", "--cap-drop", "ALL"]
    assert unavailable().wrap(["job"], ()) == ["job"]


def _linux_with_working_sandbox(monkeypatch, euid):
    monkeypatch.setattr(isolation_module.platform, "system", lambda: "Linux")
    monkeypatch.setattr(isolation_module.shutil, "which", lambda name: "/usr/bin/bwrap")
    monkeypatch.setattr(isolation_module, "_probe",
                        lambda bwrap: (True, "bubblewrap: test", True, isolation_module.NESTED_USERNS_DISABLED))
    monkeypatch.setattr(isolation_module.os, "geteuid", lambda: euid)


def test_a_root_agent_never_reports_isolation_as_available(monkeypatch, caplog):
    _linux_with_working_sandbox(monkeypatch, euid=0)

    found = detect(environment={})
    assert found.available is False and "root" in found.reason
    # Its jobs still run in the capability-dropped sandbox, one at a time.
    assert found.bwrap == "/usr/bin/bwrap" and found.disable_userns is True
    with pytest.raises(ValueError, match="root"):
        detect(environment={ISOLATION_VARIABLE: "required"})
    with caplog.at_level(logging.WARNING, logger="artio_orchestra_agent.isolation"):
        warn(found)
    assert "NOT ISOLATED" in caplog.text and "ONE AT A TIME" in caplog.text and "10001" in caplog.text

    _linux_with_working_sandbox(monkeypatch, euid=10001)
    assert detect(environment={ISOLATION_VARIABLE: "required"}).available is True


ROOT_ESCAPE = r"""
import ctypes, json, os, sys
root, other_token, own_token, secret_file = sys.argv[1:5]
libc = ctypes.CDLL(None, use_errno=True)
MNT_DETACH, CLONE_NEWUSER, CLONE_NEWNS = 2, 0x10000000, 0x00020000

def umount(path):
    if libc.umount2(path.encode(), MNT_DETACH) == 0:
        return "UNMOUNTED"
    return "ERROR " + os.strerror(ctypes.get_errno())

def read(path):
    try:
        return open(path).read()
    except OSError as error:
        return "ERROR " + type(error).__name__

status = dict(line.split(":", 1) for line in open("/proc/self/status") if ":" in line)
report = {"cap_eff": status["CapEff"].strip(), "secret_umount": umount(secret_file), "root_umount": umount(root)}
# Then a nested user namespace, where the job would hold capabilities again.
if libc.unshare(CLONE_NEWUSER | CLONE_NEWNS) == 0:
    report["nested"] = "CREATED"
    report["nested_secret_umount"] = umount(secret_file)
    report["nested_root_umount"] = umount(root)
else:
    report["nested"] = "ERROR " + os.strerror(ctypes.get_errno())
report.update(other=read(other_token), own=read(own_token), secret=read(secret_file))
print(json.dumps(report))
"""


def _escape_attempt(isolation, root, secret_file):
    """Run ROOT_ESCAPE as a job of ``isolation``, with another run's token
    and this run's own under ``root``; its report."""
    import subprocess

    def token_directory(token):
        directory = Path(tempfile.mkdtemp(prefix="artio-orchestra-workload-", dir=root))
        (directory / "token").write_text(token)
        return directory

    other = token_directory("token-of-run-A")
    own = token_directory("token-of-run-B")
    completed = subprocess.run(  # nosec B603 -- the test's own interpreter and script, inside the sandbox
        isolation.wrap(python(ROOT_ESCAPE) + [str(root), str(other / "token"), str(own / "token"),
                                              str(secret_file)], [str(own)]),
        stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.PIPE, timeout=60, check=False,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", "replace")
    report = json.loads(completed.stdout.decode("utf-8"))
    assert report["own"] == "token-of-run-B", report
    return report


@pytest.mark.skipif(platform.system() != "Linux", reason="bubblewrap sandboxes need Linux")
def test_a_root_launched_job_cannot_unmount_its_sandbox_or_read_another_runs_token(tmp_path, monkeypatch):
    if os.geteuid() != 0:
        if os.environ.get("ARTIO_ORCHESTRA_TEST_REQUIRE_ROOT_SANDBOX") == "1":
            pytest.fail("this test must run as root here (CI runs it under sudo)")
        pytest.skip("runs as root (CI runs it under sudo); the Agent's images run as uid 10001")
    root = ensure_private_directory(tmp_path / "private")
    secret_file = tmp_path / "kafka-password"
    secret_file.write_text("agent-kafka-secret")
    monkeypatch.setenv("ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE", str(secret_file))
    isolation = detect(private_roots=[root], environment=dict(os.environ))
    if isolation.bwrap is None:
        pytest.fail("no bubblewrap sandbox for a root Agent here: " + isolation.reason)

    report = _escape_attempt(isolation, root, secret_file)

    assert report["cap_eff"] == "0000000000000000", report
    for name in ("secret_umount", "root_umount", "nested_secret_umount", "nested_root_umount"):
        assert report.get(name, "ERROR not attempted").startswith("ERROR"), (name, report)
    assert report["other"].startswith("ERROR"), report
    assert report["secret"] == "" or report["secret"].startswith("ERROR"), report
    assert report["own"] == "token-of-run-B"
    # And the Agent does not call this isolation: root's jobs run one at a time.
    assert isolation.available is False and "root" in isolation.reason


# ── pentest round 5, R5-1: a bubblewrap that cannot apply --disable-userns ──
#
# bubblewrap applies --disable-userns by setting user.max_user_namespaces in
# the sandbox, which a read-only /proc/sys refuses. On v1.6.4 that failed the
# whole probe, so a working capability-dropped sandbox was reported
# unavailable (and a root Agent's jobs ran with no sandbox at all). The
# sandbox is now used without it once the probe has shown, from inside it,
# that a nested user namespace cannot regain the job's view.

BWRAP_WITHOUT_DISABLE_USERNS = """#!/bin/sh
# bubblewrap on a host whose /proc/sys is read-only (simulated): every other
# option is the real bubblewrap's.
for argument in "$@"; do
    if [ "$argument" = --disable-userns ]; then
        echo "bwrap: Can't write to /proc/sys/user/max_user_namespaces: Read-only file system" >&2
        exit 1
    fi
done
exec {real} "$@"
"""


@pytest.mark.skipif(platform.system() != "Linux", reason="bubblewrap sandboxes need Linux")
def test_a_sandbox_that_cannot_disable_userns_is_used_once_a_nested_userns_is_proven_harmless(
        tmp_path, monkeypatch, caplog):
    root = ensure_private_directory(tmp_path / "private")
    secret_file = tmp_path / "kafka-password"
    secret_file.write_text("agent-kafka-secret")
    monkeypatch.setenv("ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE", str(secret_file))
    working = detect(private_roots=[root], environment=dict(os.environ))
    if working.bwrap is None:
        if "1" in (os.environ.get("ARTIO_ORCHESTRA_TEST_REQUIRE_ISOLATION"),
                   os.environ.get("ARTIO_ORCHESTRA_TEST_REQUIRE_ROOT_SANDBOX")):
            pytest.fail("no bubblewrap sandbox here: " + working.reason)
        pytest.skip("no bubblewrap sandbox on this host ({})".format(working.reason))
    shims = tmp_path / "bin"
    shims.mkdir()
    shim = shims / "bwrap"
    shim.write_text(BWRAP_WITHOUT_DISABLE_USERNS.format(real=working.bwrap))
    shim.chmod(0o755)
    monkeypatch.setenv("PATH", "{}{}{}".format(shims, os.pathsep, os.environ["PATH"]))

    with caplog.at_level(logging.INFO, logger="artio_orchestra_agent.isolation"):
        found = detect(private_roots=[root], environment=dict(os.environ))
        warn(found)

    assert found.bwrap == str(shim), found.reason
    assert found.disable_userns is False and "--disable-userns" not in found.wrap(["job"], ())
    assert found.nested_userns.startswith(("nested user namespaces cannot be created",
                                           "a nested user namespace cannot unmount")), found.nested_userns
    assert "Read-only file system" in found.nested_userns
    assert "LOCAL_POD sandbox, nested user namespaces: " + found.nested_userns in caplog.text
    if os.geteuid() == 0:
        assert found.available is False and "root" in found.reason
    else:
        assert found.available is True, found.reason

    # And a job in that sandbox, directly and from a nested user namespace,
    # can neither unmount its view nor read another run's token or the secret.
    report = _escape_attempt(found, root, secret_file)
    assert report["cap_eff"] == "0000000000000000", report
    for name in ("secret_umount", "root_umount", "nested_secret_umount", "nested_root_umount"):
        assert report.get(name, "ERROR not attempted").startswith("ERROR"), (name, report)
    assert report["other"].startswith("ERROR"), report
    assert report["secret"] == "" or report["secret"].startswith("ERROR"), report


def test_the_probe_falls_back_to_a_proven_nested_userns_check_where_disable_userns_fails(monkeypatch):
    applied = []

    def capability_check(bwrap, disable_userns):
        applied.append(disable_userns)
        if disable_userns:
            return None, "bwrap: Can't write to /proc/sys/user/max_user_namespaces: Read-only file system"
        return True, ""

    monkeypatch.setattr(isolation_module, "_supports_disable_userns", lambda bwrap: True)
    monkeypatch.setattr(isolation_module, "_capability_check", capability_check)
    monkeypatch.setattr(isolation_module, "_nested_userns_check",
                        lambda bwrap, why: (True, isolation_module.NESTED_USERNS_LOCKED.format(why)))
    works, _, disable_userns, nested = isolation_module._probe("/usr/bin/bwrap")
    assert works is True and disable_userns is False and applied == [True, False]
    assert nested.startswith("a nested user namespace cannot unmount") and "Read-only file system" in nested

    # Neither protection shown: unavailable, as on v1.6.4, and required refuses.
    monkeypatch.setattr(isolation_module, "_nested_userns_check",
                        lambda bwrap, why: (False, "a nested user namespace revealed a hidden path"))
    assert isolation_module._probe("/usr/bin/bwrap")[:2] == (False, "a nested user namespace revealed a hidden path")
    monkeypatch.setattr(isolation_module.platform, "system", lambda: "Linux")
    monkeypatch.setattr(isolation_module.shutil, "which", lambda name: "/usr/bin/bwrap")
    monkeypatch.setattr(isolation_module.os, "geteuid", lambda: 10001)
    found = detect(environment={})
    assert found.available is False and found.bwrap is None and found.nested_userns == ""
    with pytest.raises(ValueError, match="revealed"):
        detect(environment={ISOLATION_VARIABLE: "required"})

    # Where --disable-userns works it is used, and nothing else is needed.
    applied.clear()
    monkeypatch.setattr(isolation_module, "_capability_check", lambda bwrap, disable_userns: (True, ""))
    assert isolation_module._probe("/usr/bin/bwrap")[2:] == (True, isolation_module.NESTED_USERNS_DISABLED)
    # A sandbox that keeps capabilities is never retried without it.
    monkeypatch.setattr(isolation_module, "_capability_check",
                        lambda bwrap, disable_userns: (False, "a job in the bubblewrap sandbox still holds capabilities"))
    assert isolation_module._probe("/usr/bin/bwrap")[0] is False


@pytest.mark.parametrize("returncode, stdout, proven", [
    (0, b"refused\n", "nested user namespaces cannot be created"),
    (0, b"locked\n", "a nested user namespace cannot unmount"),
    (4, b"", None),
    (5, b"", None),
    (1, b"", None),
])
def test_the_nested_userns_check_passes_only_when_nothing_is_revealed(monkeypatch, returncode, stdout, proven):
    seen = {}

    def run_sandbox(bwrap, disable_userns, extra, script, arguments=()):
        seen.update(disable_userns=disable_userns, extra=list(extra), arguments=list(arguments))
        return isolation_module.subprocess.CompletedProcess([bwrap], returncode, stdout, b"bwrap: failed")

    monkeypatch.setattr(isolation_module, "_run_sandbox", run_sandbox)
    ok, text = isolation_module._nested_userns_check("/usr/bin/bwrap", "Read-only file system")
    root, secret = seen["arguments"][:2]
    # The check runs in a sandbox shaped like a job's, without --disable-userns.
    assert seen["disable_userns"] is False
    assert seen["extra"] == ["--tmpfs", root, "--ro-bind", "/dev/null", secret]
    if proven:
        assert ok is True and text.startswith(proven) and "Read-only file system" in text
    else:
        assert ok is False and "--disable-userns could not be applied" in text


# ── no isolation: the Agent's own /proc is closed to its jobs ────────────────
#
# Pentest round 2, E-1 fallback mode: without bubblewrap a LOCAL_POD job runs
# as the Agent's user, and a same-user process can read /proc/<pid>/environ
# (the environment the Agent was started with, secrets and all), mem and
# fd/* of the Agent. The Agent here is a real separate process wired the way
# the Agent wires itself (app.local_driver_for) on a host whose bubblewrap
# probe fails; its job reports what it could read of its parent and of itself.

FALLBACK_AGENT = r"""
import json, os, sys, time
from pathlib import Path
from artio_orchestra_agent import isolation
from artio_orchestra_agent.app import local_driver_for
sys.path.insert(0, sys.argv[2])
from test_local_pod_isolation import plan, python

# A host where per-run namespaces are refused (a container's seccomp
# profile, no bubblewrap): the fallback mode under test.
isolation.shutil.which = lambda name: None
work = Path(sys.argv[1])
driver = local_driver_for(work / "logs", work / "private", None)
assert not driver.isolation.available, driver.isolation.reason
# A file the Agent holds open, and makes inheritable.
held = os.open(str(work / "held"), os.O_RDONLY)
os.set_inheritable(held, True)
job = plan(python(sys.argv[3]) + [str(os.getpid()), str(os.getsid(0))], {"MODE": "job"})
deadline = time.monotonic() + 60
while time.monotonic() < deadline:
    result = driver.advance(job)
    if result is not None:
        break
    time.sleep(0.05)
else:
    raise SystemExit("job did not finish")
assert result.exit_code == 0, result.error
print(result.outputs["stdout"])
"""

FALLBACK_JOB = r"""
import ctypes, json, os, sys
agent, agent_session = sys.argv[1], int(sys.argv[2])

def attempt(action):
    try:
        return "READ " + repr(action())[:200]
    except OSError as error:
        return "ERROR " + type(error).__name__

def read_mem():
    maps = open("/proc/%s/maps" % agent).readline()
    start = int(maps.split("-")[0], 16)
    with open("/proc/%s/mem" % agent, "rb") as handle:
        handle.seek(start)
        return handle.read(16)

def agent_fds():
    return [os.readlink("/proc/%s/fd/%s" % (agent, fd)) for fd in os.listdir("/proc/%s/fd" % agent)]

open_fds = []
for fd in range(256):
    try:
        os.fstat(fd)
        open_fds.append(fd)
    except OSError:
        pass
libc = ctypes.CDLL(None)
print(json.dumps({
    "agent_environ": attempt(lambda: open("/proc/%s/environ" % agent, "rb").read()),
    "agent_task_environ": attempt(lambda: [open("/proc/%s/task/%s/environ" % (agent, task), "rb").read()
                                           for task in os.listdir("/proc/%s/task" % agent)]),
    "agent_mem": attempt(read_mem),
    "agent_maps": attempt(lambda: open("/proc/%s/maps" % agent).read()),
    "agent_fds": attempt(agent_fds),
    "self_environ": attempt(lambda: open("/proc/self/environ", "rb").read()),
    "self_mode": "MODE=job" in open("/proc/self/environ", "rb").read().decode("utf-8", "replace"),
    "self_dumpable": libc.prctl(3, 0, 0, 0, 0),
    "open_fds": open_fds,
    "stdin": os.readlink("/proc/self/fd/0"),
    "own_session": os.getsid(0) == os.getpid() and os.getsid(0) != agent_session,
}))
"""


@pytest.mark.skipif(platform.system() != "Linux", reason="/proc and prctl(PR_SET_DUMPABLE) are Linux's; "
                    "elsewhere the Agent runs LOCAL_POD jobs one at a time (tested above)")
@pytest.mark.skipif(platform.system() == "Linux" and os.geteuid() == 0,
                    reason="root reads every process's /proc; the Agent runs as a service user")
def test_an_unisolated_job_cannot_read_the_agents_proc_files(tmp_path):
    (tmp_path / "held").write_text("held open by the Agent")
    secret = "postgresql://agent:agent-dsn-secret@db/bus"
    environment = {
        **{name: value for name, value in os.environ.items() if not name.startswith("ARTIO_")},
        "ARTIO_ORCHESTRA_BUS_DATABASE": secret,
        "PYTHONPATH": os.pathsep.join(sys.path),
    }
    import subprocess

    completed = subprocess.run(  # nosec B603 -- the test's own interpreter and scripts
        python(FALLBACK_AGENT) + [str(tmp_path), str(Path(__file__).parent), FALLBACK_JOB],
        env=environment, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        timeout=120, check=False,
    )
    assert completed.returncode == 0, completed.stderr.decode("utf-8", "replace")
    report = json.loads(completed.stdout.decode("utf-8").strip().splitlines()[-1])

    # Nothing of the Agent's process: not the environment it was started
    # with (which held the DSN), its memory, its maps or its open files.
    for name in ("agent_environ", "agent_task_environ", "agent_mem", "agent_maps", "agent_fds"):
        assert report[name].startswith("ERROR"), (name, report[name])
    assert "agent-dsn-secret" not in completed.stdout.decode("utf-8")
    # The job's own /proc is its own: execve made it dumpable again.
    assert report["self_environ"].startswith("READ") and report["self_mode"] is True
    assert report["self_dumpable"] == 1
    # Nothing inherited beyond stdio: stdin is /dev/null, the Agent's
    # inheritable descriptor is closed, and the job leads its own session.
    assert report["open_fds"] == [0, 1, 2], report["open_fds"]
    assert report["stdin"] == "/dev/null"
    assert report["own_session"] is True


def test_the_agent_removes_its_settings_from_its_environment_once_read(monkeypatch):
    from artio_orchestra_agent import app as agent_app

    # main() clears these from this process too. Setting each lets monkeypatch
    # put it back: without the test database's name, every later test that
    # needs one was skipped.
    for name in [name for name in os.environ if name.startswith("ARTIO_")]:
        monkeypatch.setenv(name, os.environ[name])
    for name, value in AGENT_SECRETS.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("ARTIO_ORCHESTRA_AGENT_ID", "agent-a")
    protected, seen = [], {}
    # Not this test process: the /proc test above runs a separate Agent.
    monkeypatch.setattr(isolation_module, "protect_agent_process", lambda: protected.append(True), raising=False)

    class Settings:
        @staticmethod
        def from_environment():
            seen["at_read"] = dict(os.environ)
            return "settings"

    class Application:
        def __init__(self, settings):
            assert protected, "the Agent must be non-dumpable before it reads a setting"

        def stop(self, *_):
            pass

        def run(self):
            seen["at_run"] = dict(os.environ)

        def close(self):
            pass

    monkeypatch.setattr(agent_app, "AgentSettings", Settings)
    monkeypatch.setattr(agent_app, "AgentApplication", Application)
    previous = {sig: signal.getsignal(sig) for sig in (signal.SIGTERM, signal.SIGINT)}
    try:
        agent_app.main([])
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)

    assert seen["at_read"]["ARTIO_ORCHESTRA_BUS_DATABASE"] == AGENT_SECRETS["ARTIO_ORCHESTRA_BUS_DATABASE"]
    for name in (*AGENT_SECRETS, "ARTIO_ORCHESTRA_AGENT_ID"):
        if name.startswith("ARTIO_"):
            assert name not in seen["at_run"], name
            assert name not in os.environ, name
    # What is not the Agent's own setting stays (libraries read it themselves).
    assert seen["at_run"]["AWS_SECRET_ACCESS_KEY"] == "agent-aws-secret"
    assert seen["at_run"]["PATH"] == os.environ["PATH"]
