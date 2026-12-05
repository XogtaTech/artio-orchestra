from dataclasses import replace

import pytest

from artio_orchestra_master import EnvironmentKind, PostgresEnvironmentRegistry, TargetEnvironment


def environment() -> TargetEnvironment:
    return TargetEnvironment(
        environment_id="prod-eks",
        name="Finance production",
        kind=EnvironmentKind.K8S_CLUSTER,
        project_id="finance",
        region="us-east-1",
        runtime_identity_ref="irsa:finance-runner",
        serving_agents=("finance-agent-a", "finance-agent-b"),
        endpoints={"kubernetes": "https://eks.internal"},
    )


def test_environment_survives_registry_reopen(postgres_dsn) -> None:
    first_registry = PostgresEnvironmentRegistry(postgres_dsn)
    first_registry.register(environment())
    first_registry.close()

    reopened = PostgresEnvironmentRegistry(postgres_dsn)

    assert reopened.get("prod-eks") == environment()
    assert reopened.resolve_for_agent("prod-eks", "finance", "finance-agent-b") == (
        environment(),
        "finance-agent-b",
    )
    assert reopened.list_for_project("finance") == [environment()]
    reopened.close()


def test_environment_update_increments_version_and_rejects_stale_writer(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    registry.register(environment())

    updated = registry.update(
        replace(
            environment(),
            name="Finance production HA",
            serving_agents=("finance-agent-b", "finance-agent-c"),
        ),
        expected_version=1,
    )

    assert updated.version == 2
    assert updated.name == "Finance production HA"
    assert updated.serving_agents == ("finance-agent-b", "finance-agent-c")

    with pytest.raises(ValueError, match="version conflict"):
        registry.update(environment(), expected_version=1)
    registry.close()


def test_duplicate_environment_is_idempotent_but_conflicting_create_fails(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    registry.register(environment())
    registry.register(environment())

    with pytest.raises(ValueError, match="already exists"):
        registry.register(replace(environment(), region="us-west-2"))
    registry.close()


def test_delegation_grants_persist_and_are_project_scoped(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    registry.register(environment())

    assert registry.is_identity_granted("prod-eks", "finance", "irsa:finance-runner")
    assert not registry.is_identity_granted("prod-eks", "finance", "irsa:ledger-runner")
    registry.grant_identity("prod-eks", "finance", "irsa:ledger-runner")
    registry.close()

    reopened = PostgresEnvironmentRegistry(postgres_dsn)
    assert reopened.is_identity_granted("prod-eks", "finance", "irsa:ledger-runner")
    assert not reopened.is_identity_granted("prod-eks", "marketing", "irsa:ledger-runner")
    reopened.revoke_identity("prod-eks", "irsa:ledger-runner")
    assert not reopened.is_identity_granted("prod-eks", "finance", "irsa:ledger-runner")
    with pytest.raises(ValueError, match="cannot revoke"):
        reopened.revoke_identity("prod-eks", "irsa:finance-runner")
    reopened.close()
