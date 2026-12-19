from base64 import b64encode
from dataclasses import dataclass
from datetime import datetime
import json
from types import MappingProxyType
from typing import Any, Mapping, Optional, Tuple

from artio_orchestra_core import ExecutionMode, RuntimeType

from artio_orchestra_agent.generic_dag import ExecutionPlan


@dataclass(frozen=True)
class AirflowTaskSpec:
    task_id: str
    operator_class: str
    deferrable: bool
    retries: int
    execution_timeout_seconds: Optional[int]
    priority_weight: int
    pool: Optional[str]
    pool_slots: int
    max_active_tis_per_dag: Optional[int]
    upstream_task_ids: Tuple[str, ...]
    earliest_start: Optional[datetime]
    latest_start: Optional[datetime]
    must_complete_by: Optional[datetime]
    operator_kwargs: Mapping[str, Any]
    orchestration_metadata: Mapping[str, Any]


EXCHANGE_SCHEME = "oidc-exchange"


def job_visible_identity_ref(runtime_identity_ref: str) -> str:
    """The identity reference a job may see.

    A dispatched ``oidc-exchange:`` handle carries the run's signed token
    (``oidc-exchange:jwt:...``) or its exchange description; the credentials
    reach the run as files, never through the handle. The job is told only
    the scheme, so the token is never in its environment or arguments.
    """
    if runtime_identity_ref.startswith(EXCHANGE_SCHEME + ":"):
        return EXCHANGE_SCHEME
    return runtime_identity_ref


class AirflowTaskAdapter:
    REMOTE_OPERATORS = {
        RuntimeType.DATABRICKS: "airflow.providers.databricks.operators.databricks.DatabricksSubmitRunOperator",
        RuntimeType.LAMBDA: "airflow.providers.amazon.aws.operators.lambda_function.LambdaInvokeFunctionOperator",
        RuntimeType.DATAFLOW: "airflow.providers.google.cloud.operators.dataflow.DataflowStartFlexTemplateOperator",
        RuntimeType.CLOUD_FUNCTION: "airflow.providers.google.cloud.operators.functions.CloudFunctionInvokeFunctionOperator",
        RuntimeType.EMR: "airflow.providers.amazon.aws.operators.emr.EmrAddStepsOperator",
        RuntimeType.DATAPROC: "airflow.providers.google.cloud.operators.dataproc.DataprocSubmitJobOperator",
        RuntimeType.GLUE: "airflow.providers.amazon.aws.operators.glue.GlueJobOperator",
        RuntimeType.AZURE_SYNAPSE: "airflow.providers.microsoft.azure.operators.synapse.AzureSynapseRunSparkBatchOperator",
        RuntimeType.AZURE_FUNCTIONS: "airflow.providers.http.operators.http.HttpOperator",
    }
    MANAGED_SPARK_RUNTIMES = {
        RuntimeType.DATABRICKS,
        RuntimeType.EMR,
        RuntimeType.DATAPROC,
        RuntimeType.AZURE_SYNAPSE,
    }
    AWS_MANAGED_RUNTIMES = {RuntimeType.LAMBDA, RuntimeType.GLUE}
    GCP_MANAGED_RUNTIMES = {RuntimeType.DATAFLOW, RuntimeType.CLOUD_FUNCTION}
    AZURE_FUNCTION_RUNTIMES = {RuntimeType.AZURE_FUNCTIONS}

    def build(self, plan: ExecutionPlan) -> AirflowTaskSpec:
        common = self._common(plan)
        if plan.execution_mode is ExecutionMode.LOCAL_POD:
            return AirflowTaskSpec(
                operator_class="airflow.providers.cncf.kubernetes.operators.pod.KubernetesPodOperator",
                deferrable=False,
                operator_kwargs=MappingProxyType(self._local_kwargs(plan)),
                **common,
            )
        try:
            operator_class = self.REMOTE_OPERATORS[plan.runtime_type]
        except KeyError as error:
            raise ValueError(
                "no deferrable Airflow operator for {}".format(plan.runtime_type.value)
            ) from error
        if plan.runtime_type in self.MANAGED_SPARK_RUNTIMES:
            operator_kwargs = self._managed_spark_kwargs(plan)
            deferrable = plan.runtime_type is not RuntimeType.AZURE_SYNAPSE
            if deferrable:
                operator_kwargs["deferrable"] = True
        elif plan.runtime_type in self.AWS_MANAGED_RUNTIMES:
            deferrable = True
            operator_kwargs = self._aws_managed_kwargs(plan)
            operator_kwargs["deferrable"] = True
        elif plan.runtime_type in self.GCP_MANAGED_RUNTIMES:
            deferrable = plan.runtime_type is RuntimeType.DATAFLOW
            operator_kwargs = self._gcp_managed_kwargs(plan)
            if deferrable:
                operator_kwargs["deferrable"] = True
        elif plan.runtime_type in self.AZURE_FUNCTION_RUNTIMES:
            deferrable = False
            operator_kwargs = self._azure_function_kwargs(plan)
        else:
            deferrable = True
            operator_kwargs = {
                **dict(plan.target_ref),
                "deferrable": True,
                "runtime_identity_ref": job_visible_identity_ref(plan.runtime_identity_ref),
                "extra_attributes_base64": self._tail(plan),
            }
        return AirflowTaskSpec(
            operator_class=operator_class,
            deferrable=deferrable,
            operator_kwargs=MappingProxyType(operator_kwargs),
            **common,
        )

    @staticmethod
    def _managed_spark_kwargs(plan: ExecutionPlan):
        target_ref = dict(plan.target_ref)
        structured_fields = {
            RuntimeType.DATABRICKS: {"json": dict},
            RuntimeType.EMR: {"steps": list},
            RuntimeType.DATAPROC: {"job": dict},
            RuntimeType.AZURE_SYNAPSE: {"payload": dict},
        }[plan.runtime_type]
        required_fields = {
            RuntimeType.DATABRICKS: ("json",),
            RuntimeType.EMR: ("steps",),
            RuntimeType.DATAPROC: ("region", "job"),
            RuntimeType.AZURE_SYNAPSE: ("spark_pool", "payload"),
        }[plan.runtime_type]
        missing = [name for name in required_fields if not target_ref.get(name)]
        if (
            plan.runtime_type is RuntimeType.EMR
            and not target_ref.get("job_flow_id")
            and not target_ref.get("job_flow_name")
        ):
            missing.append("job_flow_id or job_flow_name")
        if missing:
            raise ValueError(
                "{} target_ref requires {}".format(
                    plan.runtime_type.value,
                    ", ".join(missing),
                )
            )
        for name, expected_type in structured_fields.items():
            try:
                value = json.loads(target_ref[name])
            except (TypeError, json.JSONDecodeError) as error:
                raise ValueError(
                    "{} target_ref.{} must be valid JSON".format(
                        plan.runtime_type.value,
                        name,
                    )
                ) from error
            if not isinstance(value, expected_type) or not value:
                raise ValueError(
                    "{} target_ref.{} must be a non-empty JSON {}".format(
                        plan.runtime_type.value,
                        name,
                        expected_type.__name__,
                    )
                )
            target_ref[name] = value
        return target_ref

    @staticmethod
    def _aws_managed_kwargs(plan: ExecutionPlan):
        target_ref = dict(plan.target_ref)
        if plan.runtime_type is RuntimeType.LAMBDA:
            function_name = target_ref.get("function_name", "").strip()
            if not function_name:
                raise ValueError("LAMBDA target_ref requires function_name")
            invocation_type = target_ref.get("invocation_type", "RequestResponse")
            if invocation_type != "RequestResponse":
                raise ValueError("LAMBDA invocation_type must be RequestResponse")
            return {
                "function_name": function_name,
                "invocation_type": invocation_type,
                "payload": target_ref.get("payload", "{}"),
            }

        job_name = target_ref.get("job_name", "").strip()
        if not job_name:
            raise ValueError("GLUE target_ref requires job_name")
        operator_kwargs = {"job_name": job_name}
        arguments = target_ref.get("arguments")
        if arguments:
            try:
                script_args = json.loads(arguments)
            except (TypeError, json.JSONDecodeError) as error:
                raise ValueError(
                    "GLUE target_ref.arguments must be valid JSON"
                ) from error
            if not isinstance(script_args, dict) or any(
                not isinstance(key, str) or not isinstance(value, str)
                for key, value in script_args.items()
            ):
                raise ValueError(
                    "GLUE target_ref.arguments must be a JSON object of strings"
                )
            operator_kwargs["script_args"] = script_args
        return operator_kwargs

    @staticmethod
    def _gcp_managed_kwargs(plan: ExecutionPlan):
        target_ref = dict(plan.target_ref)
        location = target_ref.get("location", "").strip()
        if not location:
            raise ValueError(
                "{} target_ref requires location".format(plan.runtime_type.value)
            )
        if plan.runtime_type is RuntimeType.CLOUD_FUNCTION:
            function_id = target_ref.get("function_id", "").strip()
            if not function_id:
                raise ValueError("CLOUD_FUNCTION target_ref requires function_id")
            operator_kwargs = {
                "api_version": "v1",
                "function_id": function_id,
                "input_data": target_ref.get("input_data", "{}"),
                "location": location,
            }
            project_id = target_ref.get("project_id", "").strip()
            if project_id:
                operator_kwargs["project_id"] = project_id
            return operator_kwargs
        raw_body = target_ref.get("body", "")
        try:
            body = json.loads(raw_body)
        except (TypeError, json.JSONDecodeError) as error:
            raise ValueError("DATAFLOW target_ref.body must be valid JSON") from error
        if not isinstance(body, dict):
            raise ValueError("DATAFLOW target_ref.body must be a JSON object")
        launch_parameter = body.get("launchParameter")
        if not isinstance(launch_parameter, dict) or not launch_parameter:
            raise ValueError(
                "DATAFLOW target_ref.body requires a non-empty launchParameter object"
            )
        operator_kwargs = {"location": location, "body": body}
        project_id = target_ref.get("project_id", "").strip()
        if project_id:
            operator_kwargs["project_id"] = project_id
        return operator_kwargs

    @staticmethod
    def _azure_function_kwargs(plan: ExecutionPlan):
        target_ref = dict(plan.target_ref)
        http_conn_id = target_ref.get("http_conn_id", "").strip()
        endpoint = target_ref.get("endpoint", "").strip().lstrip("/")
        if not http_conn_id:
            raise ValueError("AZURE_FUNCTIONS target_ref requires http_conn_id")
        if not endpoint:
            raise ValueError("AZURE_FUNCTIONS target_ref requires endpoint")
        if "://" in endpoint or endpoint.startswith("//") or "?" in endpoint or "#" in endpoint:
            raise ValueError(
                "AZURE_FUNCTIONS target_ref.endpoint must be a relative URL without query or fragment"
            )
        raw_payload = target_ref.get("payload", "{}")
        try:
            payload = json.loads(raw_payload)
        except (TypeError, json.JSONDecodeError) as error:
            raise ValueError(
                "AZURE_FUNCTIONS target_ref.payload must be valid JSON"
            ) from error
        if not isinstance(payload, dict):
            raise ValueError(
                "AZURE_FUNCTIONS target_ref.payload must be a JSON object"
            )
        return {
            "http_conn_id": http_conn_id,
            "endpoint": endpoint,
            "method": "POST",
            "data": json.dumps(payload, separators=(",", ":"), sort_keys=True),
            "headers": {"Content-Type": "application/json"},
            "log_response": False,
        }

    @staticmethod
    def _common(plan: ExecutionPlan):
        upstream = tuple(
            dependency.job_id or "signal__{}".format(dependency.named_token)
            for dependency in plan.dependencies
        )
        return {
            "task_id": "run__{}".format(AirflowTaskAdapter._safe_id(plan.job_id)),
            "retries": plan.retries,
            "execution_timeout_seconds": plan.timeout_seconds,
            "priority_weight": plan.priority,
            "pool": plan.resources.pool,
            "pool_slots": plan.resources.amount,
            "max_active_tis_per_dag": plan.resources.max_concurrent,
            "upstream_task_ids": upstream,
            "earliest_start": plan.earliest_start,
            "latest_start": plan.latest_start,
            "must_complete_by": plan.must_complete_by,
            "orchestration_metadata": MappingProxyType(
                {
                    "message_id": plan.message_id,
                    "correlation_id": plan.correlation_id,
                    "tenant_id": plan.tenant_id,
                    "project_id": plan.project_id,
                    "job_type": plan.job_type,
                    "target_environment_ref": plan.target_environment_ref,
                    "dependency_logic": plan.dependency_logic.value,
                    "trigger_type": plan.trigger_context.trigger_type.value,
                    "trigger_details": dict(plan.trigger_context.details),
                    "actions": tuple(plan.actions),
                    "group_id": plan.group_id,
                    "misfire_policy": plan.misfire_policy.value,
                }
            ),
        }

    @staticmethod
    def _local_kwargs(plan: ExecutionPlan):
        command = list(plan.command)
        runtime_manages_entrypoint = plan.runtime_type in (
            RuntimeType.SPARK,
            RuntimeType.SQL,
        ) or (
            plan.runtime_type is RuntimeType.PYTHON and plan.artifact_ref
        )
        if not command and plan.entrypoint and not runtime_manages_entrypoint:
            command = [plan.entrypoint]
        environment = dict(plan.environment)
        environment["ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64"] = AirflowTaskAdapter._tail(plan)
        environment["ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF"] = job_visible_identity_ref(plan.runtime_identity_ref)
        if plan.artifact_ref:
            environment["ARTIO_ORCHESTRA_ARTIFACT_REF"] = plan.artifact_ref
        if plan.runtime_type is RuntimeType.PYTHON and plan.artifact_ref and plan.entrypoint:
            environment["ARTIO_ORCHESTRA_PYTHON_ENTRYPOINT"] = plan.entrypoint
        if plan.runtime_type is RuntimeType.SQL and plan.entrypoint:
            environment["ARTIO_ORCHESTRA_SQL_ENTRYPOINT"] = plan.entrypoint
        if plan.runtime_type is RuntimeType.SPARK:
            application = plan.artifact_ref or plan.entrypoint
            if application:
                environment["ARTIO_ORCHESTRA_SPARK_APPLICATION"] = application
        return {
            "name": "artio-orchestra-{}".format(AirflowTaskAdapter._safe_id(plan.job_id)),
            "namespace": plan.target_ref.get("namespace", "default"),
            "image": plan.image,
            "cmds": command,
            "arguments": list(plan.args),
            "env_vars": environment,
            "container_resources": {
                "requests": {
                    key: value
                    for key, value in {
                        "cpu": plan.resources.cpu,
                        "memory": plan.resources.memory,
                    }.items()
                    if value is not None
                },
                "limits": ({"nvidia.com/gpu": str(plan.resources.gpu)} if plan.resources.gpu else {}),
            },
            "is_delete_operator_pod": True,
            "get_logs": True,
        }

    @staticmethod
    def _tail(plan: ExecutionPlan) -> str:
        return b64encode(plan.extra_attributes).decode("ascii")

    @staticmethod
    def _safe_id(value: str) -> str:
        normalized = "".join(character if character.isalnum() else "_" for character in value)
        return normalized.strip("_")[:200] or "job"
