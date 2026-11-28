import json
from pathlib import Path

from fastavro import parse_schema


REPOSITORY_ROOT = Path(__file__).parents[2]


def load(relative_path: str):
    return json.loads((REPOSITORY_ROOT / relative_path).read_text(encoding="utf-8"))


def test_schemas_compile_together_with_envelope_references() -> None:
    named_schemas = {}
    parse_schema(load("schemas/envelope/envelope.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/work_dispatch/work_dispatch.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/outcome/outcome.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/heartbeat/heartbeat.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/cancellation/cancel_execution.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/dead_letter/dead_letter.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/dataset/dataset.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/dataset_version/dataset_version.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/governance/artifact_reference.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/governance/evidence_event.avsc"), named_schemas=named_schemas)
    parse_schema(load("schemas/governance/ocds_profile.avsc"), named_schemas=named_schemas)

    assert "com.xogtatech.artio.orchestra.v1.Envelope" in named_schemas
    assert "com.xogtatech.artio.orchestra.v1.WorkDispatch" in named_schemas
    assert "com.xogtatech.artio.orchestra.v1.Outcome" in named_schemas
    assert "com.xogtatech.artio.orchestra.v1.ChildHeartbeat" in named_schemas
    assert "com.xogtatech.artio.orchestra.v1.CancelExecution" in named_schemas
    assert "com.xogtatech.artio.orchestra.v1.DeadLetter" in named_schemas
    assert "com.xogtatech.artio.orchestra.governance.v1.Dataset" in named_schemas
    assert "com.xogtatech.artio.orchestra.governance.v1.DatasetVersion" in named_schemas
    assert "com.xogtatech.artio.orchestra.governance.v1.ArtifactReference" in named_schemas
    assert "com.xogtatech.artio.orchestra.governance.v1.EvidenceEvent" in named_schemas
    assert "com.xogtatech.artio.orchestra.governance.v1.OcdsPublicationProfile" in named_schemas


def test_registry_requires_full_transitive_compatibility() -> None:
    policy = load("schemas/registry/compatibility-policy.json")

    assert policy["compatibility"] == "FULL_TRANSITIVE"
    assert set(policy["subjects"]) == {
        "work.dispatch-value",
        "outcome-value",
        "child-heartbeat-value",
        "cancel-execution-value",
        "dead-letter-value",
        "governance.dataset-value",
        "governance.dataset-version-value",
        "governance.artifact-reference-value",
        "governance.evidence-event-value",
        "governance.ocds-profile-value",
    }


def test_opaque_tail_exists_only_on_the_envelope() -> None:
    envelope_fields = {field["name"]: field for field in load("schemas/envelope/envelope.avsc")["fields"]}
    dispatch_fields = {field["name"] for field in load("schemas/work_dispatch/work_dispatch.avsc")["fields"]}
    outcome_fields = {field["name"] for field in load("schemas/outcome/outcome.avsc")["fields"]}

    assert envelope_fields["extra_attributes"]["type"] == "bytes"
    assert "extra_attributes" not in dispatch_fields
    assert "extra_attributes" not in outcome_fields
