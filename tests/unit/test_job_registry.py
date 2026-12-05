from dataclasses import replace

import pytest

from artio_orchestra_core import ExecutionMode, LaunchSpec, RuntimeType
from artio_orchestra_master import (
    EnvironmentKind,
    PostgresEnvironmentRegistry,
    JobDefinition,
    TargetEnvironment,
)


def environment(project_id: str = "finance") -> TargetEnvironment:
    return TargetEnvironment(
        environment_id="{}-prod".format(project_id),
        name="{} production".format(project_id.title()),
        kind=EnvironmentKind.K8S_CLUSTER,
        project_id=project_id,
        region="us-east-1",
        runtime_identity_ref="irsa:{}-runner".format(project_id),
        serving_agents=("{}-agent".format(project_id),),
    )


def job(job_id: str, dependencies=()) -> JobDefinition:
    return JobDefinition(
        job_id=job_id,
        name=job_id.replace("-", " ").title(),
        project_id="finance",
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="finance-prod",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/finance:latest",
            command=["python", "-m", job_id.replace("-", "_")],
        ),
        dependencies=tuple(dependencies),
        priority=50,
        timeout_seconds=600,
        retries=2,
        extra_attributes=b'\x00\xff{"job_owned":true}',
    )


def test_job_definition_and_opaque_tail_survive_reopen(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    registry.register(environment())
    registry.register_job(job("extract-ledger"))
    registry.register_job(job("daily-ledger", dependencies=("extract-ledger",)))
    registry.close()

    reopened = PostgresEnvironmentRegistry(postgres_dsn)

    assert reopened.get_job("finance", "daily-ledger") == job(
        "daily-ledger", dependencies=("extract-ledger",)
    )
    assert reopened.get_job("finance", "daily-ledger").extra_attributes == b'\x00\xff{"job_owned":true}'
    assert [item.job_id for item in reopened.list_jobs("finance")] == [
        "daily-ledger",
        "extract-ledger",
    ]
    reopened.close()


def test_job_requires_same_project_environment_and_existing_dependencies(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    registry.register(environment("finance"))
    registry.register(environment("marketing"))

    with pytest.raises(ValueError, match="does not belong"):
        registry.register_job(
            replace(
                job("daily-ledger"),
                launch_spec=replace(
                    job("daily-ledger").launch_spec,
                    target_environment_ref="marketing-prod",
                ),
            )
        )

    with pytest.raises(ValueError, match="unknown job dependencies"):
        registry.register_job(job("daily-ledger", dependencies=("missing",)))
    registry.close()


def test_job_update_versions_and_rolls_back_dependency_cycle(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    registry.register(environment())
    registry.register_job(job("extract-ledger"))
    registry.register_job(job("daily-ledger", dependencies=("extract-ledger",)))

    with pytest.raises(ValueError, match="contains a cycle"):
        registry.update_job(
            replace(job("extract-ledger"), dependencies=("daily-ledger",)),
            expected_version=1,
        )

    assert registry.get_job("finance", "extract-ledger") == job("extract-ledger")

    updated = registry.update_job(
        replace(job("daily-ledger", dependencies=("extract-ledger",)), priority=90),
        expected_version=1,
    )
    assert updated.version == 2
    assert updated.priority == 90

    with pytest.raises(ValueError, match="version conflict"):
        registry.update_job(job("daily-ledger"), expected_version=1)

    with pytest.raises(ValueError, match="referenced by jobs"):
        registry.update(
            replace(environment(), project_id="marketing"),
            expected_version=1,
        )
    registry.close()

