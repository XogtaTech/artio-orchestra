import json
from pathlib import Path

import pytest

from artio_orchestra_cli.app import main
from artio_orchestra_kafka import InMemoryBus
from artio_orchestra_master import EnvironmentKind, PostgresEnvironmentRegistry, TargetEnvironment
from tests.secret_files import secret_file


REPOSITORY_ROOT = Path(__file__).parents[2]
HAS_GIT_HISTORY = (REPOSITORY_ROOT / ".git").exists()


@pytest.fixture
def registry_dsn(postgres_dsn: str, monkeypatch) -> str:
    """A registry holding one environment per project, named to the CLI the
    way an operator names it: through ARTIO_ORCHESTRA_POSTGRES_DSN_FILE."""
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    for project_id in ("finance", "marketing"):
        registry.register(
            TargetEnvironment(
                environment_id="{}-prod".format(project_id),
                name="{} production".format(project_id.title()),
                kind=EnvironmentKind.K8S_CLUSTER,
                project_id=project_id,
                region="us-east-1",
                runtime_identity_ref="irsa:{}-runner".format(project_id),
                serving_agents=("{}-agent".format(project_id),),
                endpoints={"api": "https://{}.example".format(project_id)},
            )
        )
    registry.close()
    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN_FILE", secret_file(postgres_dsn))
    return postgres_dsn


def environment_file(tmp_path: Path, **changes: object) -> Path:
    value = {
        "environment_id": "analytics-prod",
        "name": "Analytics production",
        "kind": "CLOUD_PROJECT",
        "region": "us-central1",
        "runtime_identity_ref": "gcp:analytics-runner",
        "serving_agents": ["analytics-agent-a", "analytics-agent-b"],
        "endpoints": {"project": "analytics-production"},
        **changes,
    }
    path = tmp_path / "environment.json"
    path.write_text(json.dumps(value), encoding="utf-8")
    return path


@pytest.mark.skipif(not HAS_GIT_HISTORY, reason="source-only snapshot has no Git schema history")
def test_schema_validate_reports_compiled_governed_contracts(capsys) -> None:
    exit_code = main(["schema", "validate", "--repository-root", str(REPOSITORY_ROOT)])

    output = capsys.readouterr()
    assert exit_code == 0
    assert output.err == ""
    assert "Schema validation passed (FULL_TRANSITIVE)." in output.out
    assert "- heartbeat: 6 fields" in output.out
    assert "child-heartbeat-value" in output.out


@pytest.mark.skipif(not HAS_GIT_HISTORY, reason="source-only snapshot has no Git schema history")
def test_schema_validate_can_emit_machine_readable_json(capsys) -> None:
    exit_code = main([
        "schema",
        "validate",
        "--repository-root",
        str(REPOSITORY_ROOT),
        "--json",
    ])

    report = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert report["status"] == "ok"
    assert report["compatibility"] == "FULL_TRANSITIVE"
    assert {item["name"] for item in report["schemas"]} == {
        "envelope",
        "work_dispatch",
        "outcome",
        "heartbeat",
    }


def test_dead_letter_inspect_dispatches_with_machine_readable_output(
    monkeypatch, capsys
) -> None:
    monkeypatch.setattr(
        "artio_orchestra_cli.app.kafka_bus_from_environment", lambda: InMemoryBus()
    )

    exit_code = main([
        "dead-letter",
        "inspect",
        "--tenant-id",
        "xogta",
        "--repository-root",
        str(REPOSITORY_ROOT),
        "--json",
    ])

    assert exit_code == 0
    assert json.loads(capsys.readouterr().out) == []


def test_schema_validate_returns_nonzero_for_non_repository(tmp_path, capsys) -> None:
    exit_code = main(["schema", "validate", "--repository-root", str(tmp_path)])

    output = capsys.readouterr()
    assert exit_code == 1
    assert output.out == ""
    assert "Artio Orchestra command failed:" in output.err
    assert "schemas/envelope/envelope.avsc" in output.err


def test_environment_list_is_project_scoped_and_machine_readable(registry_dsn, capsys) -> None:

    exit_code = main([
        "environment",
        "list",
        "--project-id",
        "finance",
        "--json",
    ])

    environments = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert [item["environment_id"] for item in environments] == ["finance-prod"]
    assert environments[0]["kind"] == "K8S_CLUSTER"
    assert environments[0]["serving_agents"] == ["finance-agent"]
    assert environments[0]["endpoints"] == {"api": "https://finance.example"}


def test_environment_show_outputs_authoritative_record(registry_dsn, capsys) -> None:

    exit_code = main([
        "environment",
        "show",
        "finance-prod",
        "--project-id",
        "finance",
    ])

    environment = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert environment["environment_id"] == "finance-prod"
    assert environment["runtime_identity_ref"] == "irsa:finance-runner"
    assert environment["version"] == 1


def test_environment_show_hides_cross_project_record(registry_dsn, capsys) -> None:

    exit_code = main([
        "environment",
        "show",
        "marketing-prod",
        "--project-id",
        "finance",
    ])

    output = capsys.readouterr()
    assert exit_code == 1
    assert output.out == ""
    assert "environment not found" in output.err


def test_environment_inspection_refuses_without_a_database(monkeypatch, capsys) -> None:
    monkeypatch.delenv("ARTIO_ORCHESTRA_POSTGRES_DSN", raising=False)
    monkeypatch.delenv("ARTIO_ORCHESTRA_POSTGRES_DSN_FILE", raising=False)

    exit_code = main([
        "environment",
        "list",
        "--project-id",
        "finance",
    ])

    output = capsys.readouterr()
    assert exit_code == 1
    assert output.out == ""
    assert "PostgreSQL DSN is required" in output.err


def test_environment_register_persists_authoritative_record(registry_dsn, tmp_path, capsys) -> None:
    definition = environment_file(tmp_path)

    exit_code = main([
        "environment",
        "register",
        "--project-id",
        "analytics",
        "--file",
        str(definition),
        "--json",
    ])

    registered = json.loads(capsys.readouterr().out)
    assert exit_code == 0
    assert registered["environment_id"] == "analytics-prod"
    assert registered["project_id"] == "analytics"
    assert registered["kind"] == "CLOUD_PROJECT"
    assert registered["serving_agents"] == ["analytics-agent-a", "analytics-agent-b"]
    registry = PostgresEnvironmentRegistry(registry_dsn)
    assert registry.get("analytics-prod").runtime_identity_ref == "gcp:analytics-runner"
    registry.close()


def test_environment_register_is_idempotent_but_rejects_conflict(registry_dsn, tmp_path, capsys) -> None:
    definition = environment_file(tmp_path)
    arguments = [
        "environment",
        "register",
        "--project-id",
        "analytics",
        "--file",
        str(definition),
    ]

    assert main(arguments) == 0
    capsys.readouterr()
    assert main(arguments) == 0
    capsys.readouterr()
    environment_file(tmp_path, name="Conflicting name")
    assert main(arguments) == 1
    assert "already exists" in capsys.readouterr().err


def test_environment_register_rejects_unknown_fields_without_mutation(registry_dsn, tmp_path, capsys) -> None:
    definition = environment_file(tmp_path, project_id="wrong-place")

    exit_code = main([
        "environment",
        "register",
        "--project-id",
        "analytics",
        "--file",
        str(definition),
    ])

    assert exit_code == 1
    assert "unknown fields: project_id" in capsys.readouterr().err
    registry = PostgresEnvironmentRegistry(registry_dsn)
    assert registry.list_for_project("analytics") == []
    registry.close()


def test_environment_register_rejects_non_string_identity_without_mutation(registry_dsn, tmp_path, capsys) -> None:
    definition = environment_file(tmp_path, runtime_identity_ref=None)

    exit_code = main([
        "environment",
        "register",
        "--project-id",
        "analytics",
        "--file",
        str(definition),
    ])

    assert exit_code == 1
    assert "requires non-empty strings: runtime_identity_ref" in capsys.readouterr().err
    registry = PostgresEnvironmentRegistry(registry_dsn)
    assert registry.list_for_project("analytics") == []
    registry.close()