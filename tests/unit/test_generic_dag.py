from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from artio_orchestra_agent import DriverRegistry, DriverResult, GenericDagInterpreter
from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    DependencyCondition,
    DependencyLogic,
    Envelope,
    ExecutionMode,
    JobAction,
    JobDependency,
    LaunchSpec,
    LockMode,
    MessageType,
    MisfirePolicy,
    RuntimeResources,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)


NOW = datetime(2026, 7, 28, 18, 0, tzinfo=timezone.utc)


class RecordingDriver:
    def __init__(self) -> None:
        self.plans = []

    def execute(self, plan):
        self.plans.append(plan)
        return DriverResult(exit_code=0)


def rich_dispatch() -> WorkDispatch:
    return WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=NOW,
            source="master.scheduler",
            target="finance-agent-a",
            project_id="finance",
            tenant_id="xogta",
            extra_attributes=b'\x00\xff{"custom":true}',
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        priority=90,
        dependencies=[
            JobDependency(
                job_id="extract-ledger",
                condition=DependencyCondition.SUCCESS,
                exit_codes=[0],
                lookback_seconds=86400,
            )
        ],
        dependency_logic=DependencyLogic.ALL,
        timeout_seconds=900,
        retries=3,
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:latest",
            entrypoint="ledger.py",
            command=["python", "-m", "ledger"],
            args=["--date", "2026-07-28"],
            env={"MODE": "prod"},
            resources=RuntimeResources(
                cpu="1",
                memory="2Gi",
                pool="finance",
                amount=2,
                max_concurrent=4,
                lock_mode=LockMode.EXCLUSIVE,
            ),
            artifact_ref="s3://artifacts/ledger.whl",
            target_ref={"namespace": "finance"},
            runtime_identity_ref="irsa:ledger-runner",
        ),
        trigger_context=TriggerContext(
            trigger_type=TriggerType.TIME,
            triggered_at=NOW,
            scheduled_for=NOW,
            details={"calendar": "us-business-days"},
        ),
        actions=[
            JobAction(
                on=ActionEvent.FAILURE,
                action_type=ActionType.NOTIFY,
                parameters={"channel": "finance-ops"},
            )
        ],
        group_id="finance-close",
        earliest_start=NOW - timedelta(minutes=5),
        latest_start=NOW + timedelta(minutes=10),
        must_complete_by=NOW + timedelta(hours=1),
        misfire_policy=MisfirePolicy.RUN_ONCE,
    )


def test_generic_dag_maps_every_standard_execution_field_and_opaque_tail() -> None:
    work = rich_dispatch()

    plan = GenericDagInterpreter().interpret(work)

    assert plan.message_id == work.envelope.message_id
    assert plan.correlation_id == work.envelope.correlation_id
    assert (plan.tenant_id, plan.project_id) == ("xogta", "finance")
    assert (plan.job_id, plan.job_type) == (work.job_id, work.job_type)
    assert plan.runtime_type is work.launch_spec.runtime_type
    assert plan.execution_mode is work.launch_spec.execution_mode
    assert plan.target_environment_ref == work.launch_spec.target_environment_ref
    assert plan.runtime_identity_ref == work.launch_spec.runtime_identity_ref
    assert (plan.image, plan.entrypoint) == (work.launch_spec.image, work.launch_spec.entrypoint)
    assert plan.command == tuple(work.launch_spec.command)
    assert plan.args == tuple(work.launch_spec.args)
    assert dict(plan.environment) == work.launch_spec.env
    assert plan.resources == work.launch_spec.resources
    assert plan.artifact_ref == work.launch_spec.artifact_ref
    assert dict(plan.target_ref) == work.launch_spec.target_ref
    assert (plan.priority, plan.retries, plan.timeout_seconds) == (90, 3, 900)
    assert plan.dependencies == tuple(work.dependencies)
    assert plan.dependency_logic is work.dependency_logic
    assert plan.trigger_context == work.trigger_context
    assert plan.actions == tuple(work.actions)
    assert plan.group_id == work.group_id
    assert plan.earliest_start == work.earliest_start
    assert plan.latest_start == work.latest_start
    assert plan.must_complete_by == work.must_complete_by
    assert plan.misfire_policy is MisfirePolicy.RUN_ONCE
    assert plan.extra_attributes == b'\x00\xff{"custom":true}'

    with pytest.raises(TypeError):
        plan.environment["MODE"] = "mutated"  # type: ignore[index]


def test_generic_dag_requires_resolved_identity() -> None:
    work = rich_dispatch()
    unresolved = replace(
        work,
        launch_spec=replace(work.launch_spec, runtime_identity_ref=None),
    )

    with pytest.raises(ValueError, match="resolve runtime_identity_ref"):
        GenericDagInterpreter().interpret(unresolved)


def test_driver_registry_selects_by_runtime_type_and_rejects_missing_driver() -> None:
    registry = DriverRegistry()
    driver = RecordingDriver()
    registry.register((RuntimeType.PYTHON,), driver)
    plan = GenericDagInterpreter().interpret(rich_dispatch())

    result = registry.resolve(plan.runtime_type).execute(plan)

    assert result.exit_code == 0
    assert driver.plans == [plan]
    with pytest.raises(ValueError, match="no driver registered"):
        registry.resolve(RuntimeType.DATABRICKS)
