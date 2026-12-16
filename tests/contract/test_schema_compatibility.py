import json
from pathlib import Path

import pytest
from avro import schema

from artio_orchestra_cli.schema_compatibility import (
    _git_environment,
    check_repository,
    compatibility_errors,
)


REPOSITORY_ROOT = Path(__file__).resolve().parents[2]
HAS_GIT_HISTORY = (REPOSITORY_ROOT / ".git").exists()


def record(fields: object) -> schema.Schema:
    return schema.parse(json.dumps({"type": "record", "name": "Contract", "fields": fields}))


def test_defaulted_field_is_backward_and_forward_compatible() -> None:
    historical = record([{"name": "id", "type": "string"}])
    current = record([
        {"name": "id", "type": "string"},
        {"name": "note", "type": ["null", "string"], "default": None},
    ])

    assert compatibility_errors(current, historical, "contract", "baseline") == []


def test_required_field_is_rejected_as_backward_incompatible() -> None:
    historical = record([{"name": "id", "type": "string"}])
    current = record([
        {"name": "id", "type": "string"},
        {"name": "required", "type": "string"},
    ])

    assert compatibility_errors(current, historical, "contract", "baseline") == [
        "contract is not backward compatible with baseline: required"
    ]


@pytest.mark.skipif(
    not HAS_GIT_HISTORY,
    reason="source-only delivery excludes Git history required for transitive schema checks",
)
def test_current_contracts_are_full_transitive_from_governance_baseline() -> None:
    baseline = Path("ci/schema-baseline.txt").read_text(encoding="utf-8").strip()

    assert len(baseline) == 40
    assert check_repository() == []


def test_schema_history_reads_ignore_machine_git_configuration() -> None:
    environment = _git_environment()

    assert environment["GIT_CONFIG_GLOBAL"] == "/dev/null"
    assert environment["GIT_CONFIG_SYSTEM"] == "/dev/null"