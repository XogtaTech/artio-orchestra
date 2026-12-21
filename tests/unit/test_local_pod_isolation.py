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
