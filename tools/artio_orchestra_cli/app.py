import argparse
import json
import os
import sys
from dataclasses import asdict
from pathlib import Path
from typing import Dict, List, Optional, Sequence

from ci.check_schema_compatibility import check_repository
from artio_orchestra_core import ContractCodec
from artio_orchestra_master import (
    EnvironmentKind,
    EnvironmentRegistry,
    PostgresEnvironmentRegistry,
    TargetEnvironment,
    transfer_sqlite_to_postgres,
)
from artio_orchestra_cli.dead_letters import kafka_bus_from_environment, process_dead_letters
from artio_orchestra_cli.demo import seed as seed_hello_world_jobs


SCHEMA_PATHS = {
    "envelope": "schemas/envelope/envelope.avsc",
    "work_dispatch": "schemas/work_dispatch/work_dispatch.avsc",
    "outcome": "schemas/outcome/outcome.avsc",
    "heartbeat": "schemas/heartbeat/heartbeat.avsc",
}
ENVIRONMENT_FIELDS = {
    "environment_id",
    "name",
    "kind",
    "region",
    "runtime_identity_ref",
    "serving_agents",
    "endpoints",
}
REQUIRED_ENVIRONMENT_FIELDS = ENVIRONMENT_FIELDS - {"endpoints"}
ENVIRONMENT_TEXT_FIELDS = {
    "environment_id",
    "name",
    "kind",
    "region",
    "runtime_identity_ref",
}


def validate_schemas(repository_root: Path) -> Dict[str, object]:
    repository_root = repository_root.resolve()
    ContractCodec(repository_root)
    errors = check_repository(repository_root)
    if errors:
        raise ValueError("; ".join(errors))

    policy_path = repository_root / "schemas/registry/compatibility-policy.json"
    policy = json.loads(policy_path.read_text(encoding="utf-8"))
    schemas = []
    for name, relative_path in SCHEMA_PATHS.items():
        value = json.loads((repository_root / relative_path).read_text(encoding="utf-8"))
        schemas.append(
            {"name": name, "path": relative_path, "fields": len(value["fields"])}
        )
    return {
        "status": "ok",
        "compatibility": policy["compatibility"],
        "subjects": sorted(policy["subjects"]),
        "schemas": schemas,
    }


def _environment_value(environment: TargetEnvironment) -> Dict[str, object]:
    value = asdict(environment)
    value["kind"] = environment.kind.value
    value["serving_agents"] = list(environment.serving_agents)
    value["endpoints"] = dict(environment.endpoints)
    return value


def list_environments(
    database: Optional[Path], project_id: str, postgres_dsn: Optional[str] = None
) -> List[Dict[str, object]]:
    registry = _environment_registry(database, postgres_dsn)
    try:
        return [_environment_value(item) for item in registry.list_for_project(project_id)]
    finally:
        registry.close()


def show_environment(
    database: Optional[Path],
    project_id: str,
    environment_id: str,
    postgres_dsn: Optional[str] = None,
) -> Dict[str, object]:
    registry = _environment_registry(database, postgres_dsn)
    try:
        environment = registry.get(environment_id)
        if environment.project_id != project_id:
            raise KeyError("environment not found")
        return _environment_value(environment)
    finally:
        registry.close()


def register_environment(
    database: Optional[Path],
    project_id: str,
    definition_path: Path,
    postgres_dsn: Optional[str] = None,
) -> Dict[str, object]:
    value = json.loads(definition_path.read_text(encoding="utf-8"))
    if not isinstance(value, dict):
        raise ValueError("environment definition must be a JSON object")
    fields = set(value)
    missing = REQUIRED_ENVIRONMENT_FIELDS - fields
    unknown = fields - ENVIRONMENT_FIELDS
    if missing:
        raise ValueError("environment definition missing fields: {}".format(", ".join(sorted(missing))))
    if unknown:
        raise ValueError("environment definition has unknown fields: {}".format(", ".join(sorted(unknown))))
    invalid_text = [
        field
        for field in sorted(ENVIRONMENT_TEXT_FIELDS)
        if not isinstance(value[field], str) or not value[field].strip()
    ]
    if invalid_text:
        raise ValueError(
            "environment definition requires non-empty strings: {}".format(
                ", ".join(invalid_text)
            )
        )
    serving_agents = value["serving_agents"]
    endpoints = value.get("endpoints", {})
    if not isinstance(serving_agents, list) or not all(
        isinstance(agent, str) for agent in serving_agents
    ):
        raise ValueError("serving_agents must be an array of strings")
    if not isinstance(endpoints, dict) or not all(
        isinstance(key, str) and isinstance(endpoint, str)
        for key, endpoint in endpoints.items()
    ):
        raise ValueError("endpoints must be an object of string values")

    environment = TargetEnvironment(
        environment_id=value["environment_id"],
        name=value["name"],
        kind=EnvironmentKind(value["kind"]),
        project_id=project_id,
        region=value["region"],
        runtime_identity_ref=value["runtime_identity_ref"],
        serving_agents=tuple(serving_agents),
        endpoints=endpoints,
    )
    registry = _environment_registry(database, postgres_dsn)
    try:
        registry.register(environment)
        return _environment_value(registry.get(environment.environment_id))
    finally:
        registry.close()


def _environment_registry(
    database: Optional[Path], postgres_dsn: Optional[str] = None
) -> EnvironmentRegistry:
    if postgres_dsn:
        if database is not None:
            raise ValueError("choose either --database or PostgreSQL, not both")
        return PostgresEnvironmentRegistry(postgres_dsn)
    if database is None:
        raise ValueError("--database or ARTIO_ORCHESTRA_POSTGRES_DSN is required")
    if not database.is_file():
        raise ValueError("registry database does not exist: {}".format(database))
    return EnvironmentRegistry(database)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="artio-orchestra")
    commands = parser.add_subparsers(dest="command", required=True)
    schema_command = commands.add_parser("schema", help="Inspect message contracts")
    schema_commands = schema_command.add_subparsers(dest="schema_command", required=True)
    validate = schema_commands.add_parser(
        "validate", help="Compile and compatibility-check all message schemas"
    )
    validate.add_argument(
        "--repository-root",
        type=Path,
        default=Path.cwd(),
        help="Artio Orchestra repository checkout (default: current directory)",
    )
    validate.add_argument("--json", action="store_true", dest="as_json")

    environment = commands.add_parser("environment", help="Inspect Target Environments")
    environment_commands = environment.add_subparsers(
        dest="environment_command", required=True
    )
    for name in ("list", "show", "register"):
        command = environment_commands.add_parser(name)
        command.add_argument("--database", type=Path)
        command.add_argument(
            "--postgres-dsn-env",
            default="ARTIO_ORCHESTRA_POSTGRES_DSN",
            help="environment variable containing the PostgreSQL DSN",
        )
        command.add_argument("--project-id", required=True)
        command.add_argument("--json", action="store_true", dest="as_json")
        if name == "show":
            command.add_argument("environment_id")
        elif name == "register":
            command.add_argument("--file", type=Path, required=True, dest="definition_path")

    dead_letter = commands.add_parser(
        "dead-letter", help="Inspect or replay quarantined Kafka records"
    )
    dead_letter_commands = dead_letter.add_subparsers(
        dest="dead_letter_command", required=True
    )
    for name in ("inspect", "replay"):
        command = dead_letter_commands.add_parser(name)
        command.add_argument("--tenant-id", required=True)
        command.add_argument("--limit", type=int, default=10)
        command.add_argument(
            "--consumer-group",
            default="artio-orchestra-dead-letter-operator-{}".format(name),
        )
        command.add_argument(
            "--repository-root", type=Path, default=Path.cwd()
        )
        command.add_argument("--json", action="store_true", dest="as_json")

    storage = commands.add_parser("storage", help="Manage Master storage")
    storage_commands = storage.add_subparsers(dest="storage_command", required=True)
    transfer = storage_commands.add_parser(
        "transfer-sqlite", help="Transfer all Master tables from SQLite to PostgreSQL"
    )
    transfer.add_argument("--source", type=Path, required=True)
    transfer.add_argument(
        "--postgres-dsn-env",
        default="ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN",
        help="environment variable containing the destination PostgreSQL DSN",
    )
    transfer.add_argument("--allow-non-empty", action="store_true")
    transfer.add_argument("--json", action="store_true", dest="as_json")

    demo = commands.add_parser("demo", help="Seed runnable hello-world jobs")
    demo_commands = demo.add_subparsers(dest="demo_command", required=True)
    seed_command = demo_commands.add_parser(
        "seed", help="Register one hello-world job per runnable runtime through the Master API"
    )
    seed_command.add_argument("--base-url", default="http://127.0.0.1:8080")
    seed_command.add_argument("--project-id", required=True)
    seed_command.add_argument("--operator-id", default="artio-orchestra-cli")
    seed_command.add_argument(
        "--environment-ref",
        required=True,
        help="registered Target Environment the seeded jobs launch into",
    )
    seed_command.add_argument("--tenant-id", required=True)
    seed_command.add_argument("--child-airflow-ref", required=True)
    seed_command.add_argument("--environment-name", default="production")
    seed_command.add_argument("--json", action="store_true", dest="as_json")
    return parser


def main(arguments: Optional[Sequence[str]] = None) -> int:
    parsed = _parser().parse_args(arguments)
    try:
        postgres_dsn = (
            os.environ.get(parsed.postgres_dsn_env)
            if parsed.command in {"environment", "storage"}
            else None
        )
        if parsed.command == "schema":
            report = validate_schemas(parsed.repository_root)
        elif parsed.command == "dead-letter":
            report = process_dead_letters(
                kafka_bus_from_environment(),
                ContractCodec(parsed.repository_root),
                parsed.tenant_id,
                parsed.consumer_group,
                parsed.limit,
                replay=parsed.dead_letter_command == "replay",
            )
        elif parsed.command == "storage":
            report = transfer_sqlite_to_postgres(
                parsed.source,
                postgres_dsn or "",
                allow_non_empty=parsed.allow_non_empty,
            )
        elif parsed.command == "demo":
            report = seed_hello_world_jobs(
                parsed.base_url,
                parsed.project_id,
                parsed.operator_id,
                parsed.environment_ref,
                parsed.tenant_id,
                parsed.child_airflow_ref,
                parsed.environment_name,
            )
        elif parsed.environment_command == "list":
            report = list_environments(parsed.database, parsed.project_id, postgres_dsn)
        elif parsed.environment_command == "register":
            report = register_environment(
                parsed.database,
                parsed.project_id,
                parsed.definition_path,
                postgres_dsn,
            )
        else:
            report = show_environment(
                parsed.database,
                parsed.project_id,
                parsed.environment_id,
                postgres_dsn,
            )
    except Exception as error:
        print("Artio Orchestra command failed: {}".format(error), file=sys.stderr)
        return 1

    if parsed.as_json:
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0
    if parsed.command == "schema":
        print("Schema validation passed ({}).".format(report["compatibility"]))
        for item in report["schemas"]:
            print("- {name}: {fields} fields ({path})".format(**item))
        print("Governed subjects: {}".format(", ".join(report["subjects"])))
    elif parsed.command == "dead-letter":
        action = "Replayed" if parsed.dead_letter_command == "replay" else "Inspected"
        print("{} {} dead-letter record(s).".format(action, len(report)))
        for record in report:
            print(
                "{dead_letter_id}\t{source_topic}\t{error_type}\t{payload_size} bytes".format(
                    **record
                )
            )
    elif parsed.command == "storage":
        print(
            "Transferred {rows_transferred} row(s) across {table_count} Master tables.".format(
                rows_transferred=report["rows_transferred"],
                table_count=len(report["tables"]),
            )
        )
    elif parsed.command == "demo":
        print("Seeded {} hello-world job(s) into project {}.".format(len(report), parsed.project_id))
        for record in report:
            print("{job_id}\t{runtime_type}\t{status}".format(**record))
        print("Each job is scheduled manual-only; use Run now in the console.")
    elif parsed.environment_command == "list":
        if not report:
            print("No Target Environments found for project {}.".format(parsed.project_id))
        for environment in report:
            print(
                "{environment_id}\t{kind}\t{region}\t{name}".format(**environment)
            )
    else:
        print(json.dumps(report, indent=2, sort_keys=True))
    return 0