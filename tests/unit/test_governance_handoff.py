import json
import stat
from dataclasses import replace

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from artio_orchestra_agent import GenericDagInterpreter
from artio_orchestra_agent import DriverResult, OutcomeReporter
from artio_orchestra_agent.governance import (
    EVIDENCE_KEY,
    GovernanceEvidenceCollector,
    GovernanceHandoffManager,
)
from artio_orchestra_core import Ed25519BundleSigner, ExecutionMode
from artio_orchestra_core import ContractCodec
from artio_orchestra_kafka import InMemoryBus

from tests.unit.test_registry_and_driver import work_dispatch
from pathlib import Path


SIGNING_KEY = Ed25519PrivateKey.generate()
SIGNER = Ed25519BundleSigner("finance-agent", SIGNING_KEY)


def governed_plan(**overrides):
    governance = {
        "dataset_id": "finance.daily-ledger",
        "identity_audit_handle": "irsa:finance-runner",
        "component_version": "2.4.0",
        "container_image_digest": "sha256:" + "a" * 64,
        "definition_version": "ledger-v7",
    }
    governance.update(overrides)
    plan = GenericDagInterpreter().interpret(work_dispatch())
    return replace(
        plan,
        extra_attributes=json.dumps(
            {"artio_orchestra_governance": governance}, separators=(",", ":")
        ).encode("utf-8"),
    )


def test_local_handoff_materializes_private_canonical_context(tmp_path) -> None:
    plan = governed_plan()
    prepared, handoff = GovernanceHandoffManager(tmp_path).prepare_local(plan)

    assert handoff is not None
    assert stat.S_IMODE(handoff.context_path.stat().st_mode) == 0o600
    assert json.loads(handoff.context_path.read_text()) == {
        "tenant_id": "xogta",
        "project_id": "finance",
        "dataset_id": "finance.daily-ledger",
        "correlation_id": plan.message_id,
        "causation_id": plan.message_id,
        "environment_id": "prod-eks",
        "identity_audit_handle": "irsa:finance-runner",
        "component_version": "2.4.0",
        "container_image_digest": "sha256:" + "a" * 64,
        "definition_version": "ledger-v7",
        "schedule_instance_id": plan.schedule_instance_id,
        "attempt_id": plan.attempt_id,
        "attempt_number": plan.attempt_number,
        "retention_class": "audit-7y",
        "classification": "INTERNAL",
    }
    assert prepared.args[-4:] == (
        "--artio-orchestra-context",
        str(handoff.context_path),
        "--evidence-out",
        str(handoff.evidence_path),
    )
    descriptor = json.loads(prepared.environment["ARTIO_ORCHESTRA_GOVERNANCE_HANDOFF"])
    assert descriptor["transport"] == "FILE"
    assert descriptor["context"] == str(handoff.context_path)


def test_local_handoff_requires_dataset_id(tmp_path) -> None:
    with pytest.raises(ValueError, match="requires dataset_id"):
        GovernanceHandoffManager(tmp_path).prepare_local(governed_plan(dataset_id=""))


def test_collector_validates_and_namespaces_bundle(tmp_path) -> None:
    _, handoff = GovernanceHandoffManager(tmp_path).prepare_local(governed_plan())
    bundle = {
        "schema_version": "1.1.0",
        "project_id": "finance",
        "dataset_id": "finance.daily-ledger",
        "native_run_id": "native-1",
        "artifacts": [],
        "dataset_versions": [],
        "evidence_events": [],
        "openlineage_events": [],
    }
    handoff.evidence_path.write_text(json.dumps(bundle))

    spool_directory = handoff.context_path.parent
    encoded = GovernanceEvidenceCollector(signer=SIGNER).collect(
        handoff, b"producer-metadata"
    )

    payload = json.loads(encoded)
    assert payload[EVIDENCE_KEY]["bundle"] == bundle
    assert payload[EVIDENCE_KEY]["attestation"]["key_id"] == "finance-agent"
    assert payload["producer_extra_attributes_base64"] == "cHJvZHVjZXItbWV0YWRhdGE="
    assert not spool_directory.exists()


def test_remote_handoff_uses_credential_free_durable_uris() -> None:
    plan = replace(
        governed_plan(
            context_uri="s3://governance/context/dispatch-1.json",
            evidence_uri="s3://governance/evidence/native-1.json",
        ),
        execution_mode=ExecutionMode.REMOTE,
    )

    payload = json.loads(GovernanceHandoffManager().prepare_remote(plan))

    descriptor = payload[EVIDENCE_KEY]
    assert descriptor["transport"] == "URI"
    assert descriptor["context"]["dataset_id"] == "finance.daily-ledger"
    assert descriptor["context_uri"] == "s3://governance/context/dispatch-1.json"
    assert descriptor["evidence_uri"] == "s3://governance/evidence/native-1.json"


def test_collector_publishes_large_bundle_to_declared_uri(tmp_path) -> None:
    plan = governed_plan(evidence_uri="s3://governance/evidence/native-1.json")
    _, handoff = GovernanceHandoffManager(tmp_path).prepare_local(plan)
    bundle = {
        "schema_version": "1.1.0",
        "project_id": "finance",
        "dataset_id": "finance.daily-ledger",
        "native_run_id": "native-1",
        "artifacts": [],
        "dataset_versions": [],
        "evidence_events": [],
        "openlineage_events": [],
    }
    handoff.evidence_path.write_text(json.dumps(bundle))

    class Publisher:
        calls = []

        def publish_json(self, path, uri):
            self.calls.append((path, uri))

    publisher = Publisher()
    payload = json.loads(
        GovernanceEvidenceCollector(
            maximum_bytes=1,
            uri_publisher=publisher,
            signer=SIGNER,
        ).collect(handoff, b"")
    )

    assert payload[EVIDENCE_KEY]["schema_version"] == "1.0.0"
    assert payload[EVIDENCE_KEY]["transport"] == "URI"
    assert payload[EVIDENCE_KEY]["evidence_uri"] == (
        "s3://governance/evidence/native-1.json"
    )
    assert payload[EVIDENCE_KEY]["attestation"]["algorithm"] == "Ed25519"
    assert publisher.calls == [
        (handoff.evidence_path, "s3://governance/evidence/native-1.json")
    ]


def test_reporter_places_collected_bundle_in_final_outcome(tmp_path) -> None:
    _, handoff = GovernanceHandoffManager(tmp_path).prepare_local(governed_plan())
    bundle = {
        "schema_version": "1.1.0",
        "project_id": "finance",
        "dataset_id": "finance.daily-ledger",
        "native_run_id": "native-1",
        "artifacts": [],
        "dataset_versions": [],
        "evidence_events": [],
        "openlineage_events": [],
    }
    handoff.evidence_path.write_text(json.dumps(bundle))
    bus = InMemoryBus()
    codec = ContractCodec(Path(__file__).parents[2])
    reporter = OutcomeReporter(
        "finance-agent",
        bus,
        codec,
        governance=GovernanceEvidenceCollector(signer=SIGNER),
        tenant_id="xogta",
    )

    outcome = reporter.final(
        work_dispatch(),
        "agent-run-1",
        work_dispatch().envelope.timestamp,
        work_dispatch().envelope.timestamp,
        DriverResult(exit_code=0, governance_handoff=handoff),
    )

    assert json.loads(outcome.envelope.extra_attributes)[EVIDENCE_KEY]["bundle"] == bundle