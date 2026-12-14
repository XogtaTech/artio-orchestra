import os
import json

import pytest
import psycopg
from fastapi.testclient import TestClient

from artio_orchestra_core import ExecutionMode, LaunchSpec, RuntimeType
from artio_orchestra_master import (
    EnvironmentKind,
    JobDefinition,
    PostgresEnvironmentRegistry,
    TargetEnvironment,
    migrate_postgres,
)
from artio_orchestra_master.api import create_api
from artio_orchestra_cli.app import main
from tests.secret_files import secret_file


DSN = os.environ.get("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARTIO_ORCHESTRA_TEST_POSTGRES_DSN is not configured")


@pytest.fixture(autouse=True)
def clean_registry_tables() -> None:
    migrate_postgres(DSN)
    with psycopg.connect(DSN) as connection:
        connection.execute(
            """
            TRUNCATE job_dependencies, job_definitions, delegation_grants,
                environment_agents, target_environments CASCADE
            """
        )


def environment() -> TargetEnvironment:
    return TargetEnvironment(
        environment_id="finance-prod",
        name="Finance production",
        kind=EnvironmentKind.K8S_CLUSTER,
        project_id="finance",
        region="us-east-1",
        runtime_identity_ref="irsa:finance-runner",
        serving_agents=("finance-agent-a", "finance-agent-b"),
        endpoints={"cluster": "finance-prod"},
    )


def job(job_id: str, dependencies=()) -> JobDefinition:
    return JobDefinition(
        job_id=job_id,
        name=job_id,
        project_id="finance",
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="finance-prod",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/finance:latest",
        ),
        dependencies=tuple(dependencies),
        extra_attributes=b"\x00\xffopaque",
    )


def test_postgres_registry_preserves_environment_jobs_and_grants() -> None:
    registry = PostgresEnvironmentRegistry(DSN)
    registry.register(environment())
    registry.register(environment())
    registry.grant_identity("finance-prod", "finance", "irsa:finance-reader")
    registry.register_job(job("extract"))
    registry.register_job(job("load", ("extract",)))

    assert registry.get("finance-prod") == environment()
    assert registry.is_identity_granted(
        "finance-prod", "finance", "irsa:finance-reader"
    )
    assert registry.get_job("finance", "load") == job("load", ("extract",))
    assert registry.list_jobs("finance") == [job("extract"), job("load", ("extract",))]
    registry.close()


def test_postgres_registry_rolls_back_dependency_cycle() -> None:
    registry = PostgresEnvironmentRegistry(DSN)
    registry.register(environment())
    registry.register_job(job("first"))
    registry.register_job(job("second", ("first",)))

    with pytest.raises(ValueError, match="contains a cycle"):
        registry.update_job(job("first", ("second",)), expected_version=1)

    assert registry.get_job("finance", "first") == job("first")
    registry.close()


def test_api_registers_job_with_recovery_policy_through_postgres(monkeypatch) -> None:
    # The stores the test does not hand create_api() come from the same database.
    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN_FILE", secret_file(DSN))
    registry = PostgresEnvironmentRegistry(DSN)
    headers = {
        "X-Artio-Orchestra-Project-ID": "finance",
        "X-Artio-Orchestra-Operator-ID": "integration-test",
        # Creating an environment is a settings change (api.SETTINGS_ROUTES),
        # which takes the administrator role.
        "X-Artio-Orchestra-Operator-Roles": "artio-orchestra-admins",
    }

    with TestClient(create_api(registry)) as client:
        environment_response = client.post(
            "/projects/finance/environments",
            headers=headers,
            json={
                "environment_id": "finance-prod",
                "name": "Finance production",
                "kind": "K8S_CLUSTER",
                "region": "us-east-1",
                "runtime_identity_ref": "irsa:finance-runner",
                "serving_agents": ["finance-agent-a"],
                "endpoints": {"cluster": "finance-prod"},
            },
        )
        job_response = client.post(
            "/projects/finance/jobs",
            headers=headers,
            json={
                "job_id": "api-job",
                "name": "API job",
                "job_type": "batch",
                "launch_spec": {
                    "runtime_type": "PYTHON",
                    "target_environment_ref": "finance-prod",
                    "execution_mode": "LOCAL_POD",
                    "image": "registry.example/finance:latest",
                },
                "recovery_policy": {
                    "restart": True,
                    "restart_exit_codes": [75],
                },
            },
        )

    assert environment_response.status_code == 201
    assert job_response.status_code == 201
    assert job_response.json()["recovery_policy"] == {
        "restart": True,
        "partial_rerun": False,
        "restart_exit_codes": [75],
        "restart_error_contains": [],
        "compensating_job_id": "",
        "escalation_channels": [],
    }
    registry.close()


def test_cli_registers_and_lists_environments_through_postgres(
    tmp_path, monkeypatch, capsys
) -> None:
    definition = tmp_path / "environment.json"
    definition.write_text(json.dumps({
        "environment_id": "analytics-prod",
        "name": "Analytics production",
        "kind": "CLOUD_PROJECT",
        "region": "us-central1",
        "runtime_identity_ref": "gcp:analytics-runner",
        "serving_agents": ["analytics-agent"],
    }), encoding="utf-8")
    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN_FILE", secret_file(DSN))

    assert main([
        "environment", "register", "--project-id", "analytics",
        "--file", str(definition), "--json",
    ]) == 0
    capsys.readouterr()
    assert main([
        "environment", "list", "--project-id", "analytics", "--json",
    ]) == 0

    environments = json.loads(capsys.readouterr().out)
    assert [item["environment_id"] for item in environments] == ["analytics-prod"]