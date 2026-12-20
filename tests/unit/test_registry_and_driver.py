from datetime import datetime, timezone
from uuid import uuid4
import sys
import time

import pytest

from artio_orchestra_agent import (
    DriverResult,
    GenericDagInterpreter,
    InterruptibleLocalCommandDriver,
    LocalCommandDriver,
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
from artio_orchestra_master import EnvironmentKind, PostgresEnvironmentRegistry, TargetEnvironment


NOW = datetime(2026, 7, 28, tzinfo=timezone.utc)


def test_registry_resolves_reusable_environment_to_serving_agent(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    environment = TargetEnvironment(
        environment_id="prod-eks",
        name="Finance production",
        kind=EnvironmentKind.K8S_CLUSTER,
        project_id="finance",
        region="us-east-1",
        runtime_identity_ref="irsa:finance-runner",
        serving_agents=("finance-agent-a", "finance-agent-b"),
    )
    registry.register(environment)

    assert registry.resolve_for_agent("prod-eks", "finance") == (environment, "finance-agent-a")
    assert registry.resolve_for_agent("prod-eks", "finance", "finance-agent-b") == (
        environment,
        "finance-agent-b",
    )

    with pytest.raises(ValueError, match="does not belong"):
        registry.resolve_for_agent("prod-eks", "marketing")


def test_local_driver_maps_standard_launch_fields_to_runner() -> None:
    calls = []

    def runner(command, environment, timeout, extra_attributes):
        calls.append((list(command), dict(environment), timeout, extra_attributes))
        return DriverResult(exit_code=0, downstream_signals=["ledger.ready"])

    result = LocalCommandDriver(runner).execute(
        GenericDagInterpreter().interpret(work_dispatch())
    )

    assert calls == [
        (
            ["python", "-m", "ledger", "--date", "2026-07-28"],
            {"MODE": "prod"},
            300,
            b'{"ledger_date":"2026-07-28"}',
        )
    ]
    assert result.downstream_signals == ["ledger.ready"]


def test_local_driver_cleans_governance_spool_when_launch_fails(tmp_path) -> None:
    plan = GenericDagInterpreter().interpret(work_dispatch())
    plan = plan.__class__(**{
        **plan.__dict__,
        "extra_attributes": b'{"artio_orchestra_governance":{"dataset_id":"finance.daily-ledger","identity_audit_handle":"irsa:finance-runner","component_version":"2.4.0","container_image_digest":"sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","definition_version":"ledger-v7"}}',
    })

    def failing_runner(command, environment, timeout, extra_attributes):
        raise RuntimeError("launch failed")

    from artio_orchestra_agent.governance import GovernanceHandoffManager

    driver = LocalCommandDriver(
        failing_runner,
        governance=GovernanceHandoffManager(tmp_path),
    )

    with pytest.raises(RuntimeError, match="launch failed"):
        driver.execute(plan)
    assert list(tmp_path.iterdir()) == []


def test_interruptible_local_driver_terminates_process_and_does_not_relaunch() -> None:
    plan = GenericDagInterpreter().interpret(work_dispatch())
    plan = plan.__class__(**{**plan.__dict__, "command": [
        sys.executable, "-c", "import time; time.sleep(30)",
    ], "args": []})
    driver = InterruptibleLocalCommandDriver()

    assert driver.advance(plan) is None
    driver.cancel(plan.message_id)

    result = driver.advance(plan)
    assert result is not None
    assert result.exit_code != 0
    assert result.error == "local execution cancelled"


def test_local_driver_bounds_captured_output() -> None:
    plan = GenericDagInterpreter().interpret(work_dispatch())
    plan = plan.__class__(**{**plan.__dict__, "command": [
        sys.executable, "-c",
        "print('x' * (2 * 1024 * 1024)); print('e' * 64, file=__import__('sys').stderr)",
    ], "args": []})

    result = LocalCommandDriver().execute(plan)

    assert result.exit_code == 0
    stdout = result.outputs["stdout"]
    notice = "\n...[artio-orchestra: output truncated at 1048576 bytes; the last 65536 bytes follow]\n"
    assert len(stdout) == 1_048_576 + len(notice)
    assert notice in stdout
    # The end of the stream is kept: it is where a job says how it ended.
    assert stdout.endswith("x" * 65535 + "\n")
    assert result.error == "e" * 64 + "\n"


def test_local_driver_keeps_the_end_of_a_long_stderr() -> None:
    """artio-run reports a committed run in the last lines of its stderr; a
    run that logged more than the cap must still be recognised."""
    plan = GenericDagInterpreter().interpret(work_dispatch())
    plan = plan.__class__(**{**plan.__dict__, "command": [
        sys.executable, "-c",
        "import sys; sys.stderr.write('log line\\n' * 300000); "
        "sys.stderr.write('run committed: r-1 \\u2014 the rows are in the destination.\\n"
        "  state: /runs/r-1/run-state.json\\n'); sys.exit(3)",
    ], "args": []})

    result = LocalCommandDriver().execute(plan)

    assert result.exit_code == 3
    assert "output truncated at 1048576 bytes" in result.error
    assert result.error.endswith("  state: /runs/r-1/run-state.json\n")


def test_local_driver_tees_full_output_to_log_file(tmp_path) -> None:
    plan = GenericDagInterpreter().interpret(work_dispatch())
    plan = plan.__class__(**{**plan.__dict__, "command": [
        sys.executable, "-c",
        "import sys; sys.stdout.write('out' * 700000); "
        "print('job-side', file=sys.stderr)",
    ], "args": []})
    logs = tmp_path / "logs"

    result = LocalCommandDriver(log_directory=logs).execute(plan)

    log_file = logs / "{}.log".format(plan.message_id)
    contents = log_file.read_text()
    # The log file holds the full untruncated stream; the in-memory copy caps.
    assert len(contents) >= 2_100_000
    assert "output truncated at 1048576 bytes" in result.outputs["stdout"]


def test_interruptible_driver_streams_output_while_running(tmp_path) -> None:
    plan = GenericDagInterpreter().interpret(work_dispatch())
    plan = plan.__class__(**{**plan.__dict__, "command": [
        sys.executable, "-c",
        "print('started', flush=True); import time; time.sleep(30)",
    ], "args": []})
    logs = tmp_path / "logs"
    driver = InterruptibleLocalCommandDriver(log_directory=logs)

    assert driver.advance(plan) is None
    log_file = logs / "{}.log".format(plan.message_id)
    deadline = time.monotonic() + 5
    while "started" not in log_file.read_text() and time.monotonic() < deadline:
        time.sleep(0.05)
    assert "started" in log_file.read_text()
    driver.cancel(plan.message_id)
    result = driver.advance(plan)

    assert result is not None and result.exit_code != 0


def test_container_runtime_requires_explicit_command() -> None:
    plan = GenericDagInterpreter().interpret(work_dispatch())
    launch = plan.__class__
    container_plan = launch(
        **{
            **plan.__dict__,
            "runtime_type": RuntimeType.CONTAINER,
            "command": [],
            "entrypoint": "",
        }
    )

    with pytest.raises(ValueError, match="explicit command"):
        LocalCommandDriver()._command(container_plan)


def work_dispatch() -> WorkDispatch:
    return WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=NOW,
            source="master",
            target="finance-agent-a",
            project_id="finance",
            tenant_id="xogta",
            extra_attributes=b'{"ledger_date":"2026-07-28"}',
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        timeout_seconds=300,
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:latest",
            command=["python", "-m", "ledger"],
            args=["--date", "2026-07-28"],
            env={"MODE": "prod"},
            runtime_identity_ref="irsa:finance-runner",
        ),
        trigger_context=TriggerContext(trigger_type=TriggerType.TIME, triggered_at=NOW),
    )
