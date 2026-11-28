from dataclasses import replace
from datetime import datetime, timedelta, timezone
from uuid import uuid4

import pytest

from artio_orchestra_agent import AirflowTaskAdapter, GenericDagInterpreter
from artio_orchestra_core import (
    DependencyCondition,
    Envelope,
    ExecutionMode,
    JobDependency,
    LaunchSpec,
    LockMode,
    MessageType,
    RuntimeResources,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)


NOW = datetime(2026, 7, 28, 22, 0, tzinfo=timezone.utc)


def local_plan():
    work = WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=NOW,
            source="master.scheduler",
            target="finance-agent-a",
            project_id="finance",
            tenant_id="xogta",
            extra_attributes=b'\x00\xff{"date":"2026-07-28"}',
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        priority=90,
        dependencies=[
            JobDependency(job_id="extract-ledger", condition=DependencyCondition.SUCCESS)
        ],
        timeout_seconds=900,
        retries=3,
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:latest",
            command=["python", "-m", "ledger"],
            args=["--date", "2026-07-28"],
            env={"MODE": "prod"},
            resources=RuntimeResources(
                cpu="1",
                memory="2Gi",
                gpu=1,
                pool="finance-slots",
                amount=2,
                max_concurrent=4,
                lock_mode=LockMode.EXCLUSIVE,
            ),
            target_ref={"namespace": "finance"},
            runtime_identity_ref="irsa:ledger-runner",
        ),
        trigger_context=TriggerContext(
            trigger_type=TriggerType.TIME,
            triggered_at=NOW,
            scheduled_for=NOW,
            details={"calendar": "us-business-days"},
        ),
        earliest_start=NOW - timedelta(minutes=5),
        latest_start=NOW + timedelta(minutes=10),
        must_complete_by=NOW + timedelta(hours=1),
    )
    return GenericDagInterpreter().interpret(work)


def test_local_plan_maps_to_kubernetes_pod_operator_spec() -> None:
    task = AirflowTaskAdapter().build(local_plan())

    assert task.task_id == "run__daily_ledger"
    assert task.operator_class.endswith("KubernetesPodOperator")
    assert task.deferrable is False
    assert (task.retries, task.execution_timeout_seconds, task.priority_weight) == (3, 900, 90)
    assert (task.pool, task.pool_slots, task.max_active_tis_per_dag) == (
        "finance-slots",
        2,
        4,
    )
    assert task.upstream_task_ids == ("extract-ledger",)
    assert task.operator_kwargs["namespace"] == "finance"
    assert task.operator_kwargs["image"] == "registry.example/ledger:latest"
    assert task.operator_kwargs["cmds"] == ["python", "-m", "ledger"]
    assert task.operator_kwargs["arguments"] == ["--date", "2026-07-28"]
    assert task.operator_kwargs["env_vars"]["MODE"] == "prod"
    assert task.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64"] == "AP97ImRhdGUiOiIyMDI2LTA3LTI4In0="
    assert task.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF"] == "irsa:ledger-runner"
    assert task.operator_kwargs["container_resources"]["requests"] == {
        "cpu": "1",
        "memory": "2Gi",
    }
    assert task.operator_kwargs["container_resources"]["limits"] == {
        "nvidia.com/gpu": "1"
    }
    assert task.orchestration_metadata["trigger_type"] == "TIME"
    assert task.earliest_start == NOW - timedelta(minutes=5)
    with pytest.raises(TypeError):
        task.operator_kwargs["image"] = "mutated"  # type: ignore[index]


def test_local_artifact_is_passed_to_runtime_container() -> None:
    plan = replace(
        local_plan(),
        runtime_type=RuntimeType.JAR,
        command=(),
        artifact_ref="https://artifacts.example/ledger.jar",
    )

    task = AirflowTaskAdapter().build(plan)

    assert task.operator_kwargs["cmds"] == []
    assert task.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_ARTIFACT_REF"] == "https://artifacts.example/ledger.jar"
    assert "artifact_ref" not in task.operator_kwargs


def test_python_artifact_uses_runtime_image_entrypoint() -> None:
    plan = replace(
        local_plan(),
        command=(),
        entrypoint="jobs/ledger.py",
        artifact_ref="https://artifacts.example/ledger.py",
    )

    task = AirflowTaskAdapter().build(plan)

    assert task.operator_kwargs["cmds"] == []
    assert task.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_ARTIFACT_REF"] == (
        "https://artifacts.example/ledger.py"
    )
    assert task.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_PYTHON_ENTRYPOINT"] == "jobs/ledger.py"


def test_sql_plan_uses_runtime_image_entrypoint() -> None:
    plan = replace(
        local_plan(),
        runtime_type=RuntimeType.SQL,
        command=(),
        entrypoint="jobs/ledger.sql",
        artifact_ref="file:///artifacts/ledger.sql",
        environment={"ARTIO_ORCHESTRA_CONNECTION_REF": "secret://artio-orchestra-db/connection"},
    )

    task = AirflowTaskAdapter().build(plan)

    assert task.operator_kwargs["cmds"] == []
    assert task.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_SQL_ENTRYPOINT"] == (
        "jobs/ledger.sql"
    )
    assert task.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_CONNECTION_REF"] == (
        "secret://artio-orchestra-db/connection"
    )


def test_spark_plan_uses_runtime_image_entrypoint() -> None:
    plan = replace(
        local_plan(),
        runtime_type=RuntimeType.SPARK,
        command=(),
        entrypoint=None,
        artifact_ref="s3a://artifacts/jobs/ledger.py",
        environment={"ARTIO_ORCHESTRA_SPARK_IMAGE": "registry.example/spark-ledger:latest"},
    )

    task = AirflowTaskAdapter().build(plan)

    assert task.operator_kwargs["cmds"] == []
    assert task.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_SPARK_APPLICATION"] == (
        "s3a://artifacts/jobs/ledger.py"
    )
    assert task.operator_kwargs["env_vars"]["ARTIO_ORCHESTRA_SPARK_IMAGE"] == (
        "registry.example/spark-ledger:latest"
    )


def test_remote_plan_maps_to_deferrable_provider_operator() -> None:
    plan = local_plan()
    remote = replace(
        plan,
        runtime_type=RuntimeType.DATABRICKS,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref={"json": "{\"job_id\":42}"},
    )

    task = AirflowTaskAdapter().build(remote)

    assert task.operator_class.endswith("DatabricksSubmitRunOperator")
    assert task.deferrable is True
    assert task.operator_kwargs["deferrable"] is True
    assert task.operator_kwargs["json"] == {"job_id": 42}


@pytest.mark.parametrize(
    ("runtime_type", "target_ref", "operator_name", "structured_field"),
    [
        (
            RuntimeType.EMR,
            {"job_flow_id": "j-123", "steps": '[{"Name":"ledger"}]'},
            "EmrAddStepsOperator",
            "steps",
        ),
        (
            RuntimeType.DATAPROC,
            {"region": "us-central1", "job": '{"placement":{"clusterName":"ledger"}}'},
            "DataprocSubmitJobOperator",
            "job",
        ),
        (
            RuntimeType.AZURE_SYNAPSE,
            {"spark_pool": "ledger", "payload": '{"file":"abfss://jobs/ledger.py"}'},
            "AzureSynapseRunSparkBatchOperator",
            "payload",
        ),
    ],
)
def test_managed_spark_plan_maps_provider_contract(
    runtime_type, target_ref, operator_name, structured_field
) -> None:
    remote = replace(
        local_plan(),
        runtime_type=runtime_type,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref=target_ref,
    )

    task = AirflowTaskAdapter().build(remote)

    assert task.operator_class.endswith(operator_name)
    assert isinstance(task.operator_kwargs[structured_field], (dict, list))
    assert task.deferrable is (runtime_type is not RuntimeType.AZURE_SYNAPSE)
    assert ("deferrable" in task.operator_kwargs) is task.deferrable


@pytest.mark.parametrize(
    ("runtime_type", "target_ref", "missing"),
    [
        (RuntimeType.DATABRICKS, {"json": "not-json"}, "valid JSON"),
        (RuntimeType.EMR, {"steps": "[]"}, "job_flow_id or job_flow_name"),
        (RuntimeType.DATAPROC, {"job": "{}"}, "region"),
        (RuntimeType.AZURE_SYNAPSE, {"spark_pool": "pool"}, "payload"),
    ],
)
def test_managed_spark_plan_rejects_malformed_target(
    runtime_type, target_ref, missing
) -> None:
    remote = replace(
        local_plan(),
        runtime_type=runtime_type,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref=target_ref,
    )

    with pytest.raises(ValueError, match=missing):
        AirflowTaskAdapter().build(remote)


@pytest.mark.parametrize(
    ("runtime_type", "target_ref", "operator_name", "expected_kwargs"),
    [
        (
            RuntimeType.LAMBDA,
            {"function_name": "ledger", "payload": '{"date":"2026-07-29"}'},
            "LambdaInvokeFunctionOperator",
            {
                "function_name": "ledger",
                "invocation_type": "RequestResponse",
                "payload": '{"date":"2026-07-29"}',
            },
        ),
        (
            RuntimeType.GLUE,
            {"job_name": "ledger", "arguments": '{"--date":"2026-07-29"}'},
            "GlueJobOperator",
            {"job_name": "ledger", "script_args": {"--date": "2026-07-29"}},
        ),
    ],
)
def test_aws_managed_plan_maps_provider_contract(
    runtime_type, target_ref, operator_name, expected_kwargs
) -> None:
    remote = replace(
        local_plan(),
        runtime_type=runtime_type,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref=target_ref,
    )

    task = AirflowTaskAdapter().build(remote)

    assert task.operator_class.endswith(operator_name)
    assert task.deferrable is True
    assert task.operator_kwargs == {**expected_kwargs, "deferrable": True}
    assert "runtime_identity_ref" not in task.operator_kwargs
    assert "extra_attributes_base64" not in task.operator_kwargs


@pytest.mark.parametrize(
    ("runtime_type", "target_ref", "message"),
    [
        (RuntimeType.LAMBDA, {}, "function_name"),
        (
            RuntimeType.LAMBDA,
            {"function_name": "ledger", "invocation_type": "Event"},
            "RequestResponse",
        ),
        (RuntimeType.GLUE, {}, "job_name"),
        (
            RuntimeType.GLUE,
            {"job_name": "ledger", "arguments": "[]"},
            "JSON object of strings",
        ),
    ],
)
def test_aws_managed_plan_rejects_malformed_target(
    runtime_type, target_ref, message
) -> None:
    remote = replace(
        local_plan(),
        runtime_type=runtime_type,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref=target_ref,
    )

    with pytest.raises(ValueError, match=message):
        AirflowTaskAdapter().build(remote)


def test_dataflow_plan_maps_flex_template_contract() -> None:
    remote = replace(
        local_plan(),
        runtime_type=RuntimeType.DATAFLOW,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref={
            "project_id": "finance-prod",
            "location": "us-central1",
            "body": (
                '{"launchParameter":{"jobName":"daily-ledger",'
                '"containerSpecGcsPath":"gs://templates/ledger.json"}}'
            ),
        },
    )

    task = AirflowTaskAdapter().build(remote)

    assert task.operator_class.endswith("DataflowStartFlexTemplateOperator")
    assert task.deferrable is True
    assert task.operator_kwargs == {
        "project_id": "finance-prod",
        "location": "us-central1",
        "body": {
            "launchParameter": {
                "jobName": "daily-ledger",
                "containerSpecGcsPath": "gs://templates/ledger.json",
            }
        },
        "deferrable": True,
    }
    assert "runtime_identity_ref" not in task.operator_kwargs
    assert "extra_attributes_base64" not in task.operator_kwargs


@pytest.mark.parametrize(
    ("target_ref", "message"),
    [
        ({"body": "{}"}, "location"),
        ({"location": "us", "body": "not-json"}, "valid JSON"),
        ({"location": "us", "body": "[]"}, "JSON object"),
        ({"location": "us", "body": "{}"}, "launchParameter"),
    ],
)
def test_dataflow_plan_rejects_malformed_target(target_ref, message) -> None:
    remote = replace(
        local_plan(),
        runtime_type=RuntimeType.DATAFLOW,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref=target_ref,
    )

    with pytest.raises(ValueError, match=message):
        AirflowTaskAdapter().build(remote)


def test_cloud_function_plan_maps_synchronous_invocation_contract() -> None:
    remote = replace(
        local_plan(),
        runtime_type=RuntimeType.CLOUD_FUNCTION,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref={
            "project_id": "finance-prod",
            "location": "us-central1",
            "function_id": "daily-ledger",
            "input_data": '{"date":"2026-07-29"}',
        },
    )

    task = AirflowTaskAdapter().build(remote)

    assert task.operator_class.endswith("CloudFunctionInvokeFunctionOperator")
    assert task.deferrable is False
    assert task.operator_kwargs == {
        "api_version": "v1",
        "project_id": "finance-prod",
        "location": "us-central1",
        "function_id": "daily-ledger",
        "input_data": '{"date":"2026-07-29"}',
    }
    assert "runtime_identity_ref" not in task.operator_kwargs
    assert "extra_attributes_base64" not in task.operator_kwargs


@pytest.mark.parametrize(
    ("target_ref", "message"),
    [
        ({"function_id": "fn"}, "location"),
        ({"location": "us-central1"}, "function_id"),
    ],
)
def test_cloud_function_plan_rejects_malformed_target(
    target_ref, message
) -> None:
    remote = replace(
        local_plan(),
        runtime_type=RuntimeType.CLOUD_FUNCTION,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref=target_ref,
    )

    with pytest.raises(ValueError, match=message):
        AirflowTaskAdapter().build(remote)


def test_azure_function_plan_maps_synchronous_http_contract() -> None:
    remote = replace(
        local_plan(),
        runtime_type=RuntimeType.AZURE_FUNCTIONS,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref={
            "http_conn_id": "azure_functions_finance",
            "endpoint": "api/daily-ledger",
            "payload": '{"date":"2026-07-29"}',
        },
    )

    task = AirflowTaskAdapter().build(remote)

    assert task.operator_class.endswith("HttpOperator")
    assert task.deferrable is False
    assert task.operator_kwargs == {
        "http_conn_id": "azure_functions_finance",
        "endpoint": "api/daily-ledger",
        "method": "POST",
        "data": '{"date":"2026-07-29"}',
        "headers": {"Content-Type": "application/json"},
        "log_response": False,
    }


@pytest.mark.parametrize(
    ("target_ref", "message"),
    [
        ({"endpoint": "api/job"}, "http_conn_id"),
        ({"http_conn_id": "azure_functions"}, "endpoint"),
        (
            {
                "http_conn_id": "azure_functions",
                "endpoint": "https://example/functions/job",
            },
            "relative URL",
        ),
        (
            {
                "http_conn_id": "azure_functions",
                "endpoint": "api/job",
                "payload": "[]",
            },
            "JSON object",
        ),
    ],
)
def test_azure_function_plan_rejects_malformed_target(
    target_ref, message
) -> None:
    remote = replace(
        local_plan(),
        runtime_type=RuntimeType.AZURE_FUNCTIONS,
        execution_mode=ExecutionMode.REMOTE,
        image=None,
        target_ref=target_ref,
    )

    with pytest.raises(ValueError, match=message):
        AirflowTaskAdapter().build(remote)


def test_remote_plan_rejects_runtime_without_provider_operator() -> None:
    plan = replace(
        local_plan(),
        runtime_type=RuntimeType.CONTAINER,
        execution_mode=ExecutionMode.REMOTE,
    )

    with pytest.raises(ValueError, match="no deferrable Airflow operator"):
        AirflowTaskAdapter().build(plan)
