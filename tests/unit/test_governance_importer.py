import json
from dataclasses import replace
from datetime import datetime, timezone

import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from artio_orchestra_core import (
    Dataset,
    Ed25519BundleSigner,
    Ed25519BundleVerifier,
    Envelope,
    MessageType,
    Outcome,
    OutcomeStatus,
)
from artio_orchestra_master.dataset_registry import PostgresDatasetRegistry
from artio_orchestra_master.evidence_store import PostgresEvidenceStore
from artio_orchestra_master.governance import (
    EVIDENCE_KEY,
    GovernanceBundleImporter,
    RemoteAttestationMissing,
)


NOW = datetime(2026, 8, 1, 12, tzinfo=timezone.utc)
SIGNING_KEY = Ed25519PrivateKey.generate()
SIGNER = Ed25519BundleSigner("finance-agent", SIGNING_KEY)
VERIFIER = Ed25519BundleVerifier({"finance-agent": SIGNING_KEY.public_key()})


def test_importer_persists_complete_bundle_idempotently(postgres_dsn) -> None:
    datasets = PostgresDatasetRegistry(postgres_dsn)
    datasets.register(
        Dataset(
            dataset_id="finance.daily-ledger",
            tenant_id="xogta",
            project_id="finance",
            name="Daily ledger",
            owner_id="finance-owner",
            steward_id="finance-steward",
            created_at=NOW,
            updated_at=NOW,
        )
    )
    evidence = PostgresEvidenceStore(postgres_dsn)
    importer = GovernanceBundleImporter(datasets, evidence, verifier=VERIFIER)
    outcome = governed_outcome(bundle())

    assert importer.import_outcome(outcome)
    assert importer.import_outcome(outcome)

    assert evidence.get_artifact("finance", "native-1:manifest").producer_run_id == "native-1"
    assert datasets.get_version("finance", "daily-ledger:v1").dataset_id == "finance.daily-ledger"
    event = evidence.get_event("finance", "native-1:transform")
    assert event.produced_dataset_version_ids == [
        "daily-ledger:v1"
    ]
    assert event.schedule_instance_id == outcome.schedule_instance_id
    assert event.attempt_id == outcome.attempt_id
    assert event.attempt_number == outcome.attempt_number
    assert evidence.list_openlineage_events("finance")[0]["run"]["runId"] == "native-1"
    evidence.close()

    reopened_event = PostgresEvidenceStore(postgres_dsn).get_event(
        "finance", "native-1:transform"
    )
    assert reopened_event.schedule_instance_id == outcome.schedule_instance_id
    assert reopened_event.attempt_id == outcome.attempt_id


def test_importer_rejects_cross_tenant_bundle(postgres_dsn) -> None:
    document = bundle()
    document["artifacts"][0]["tenant_id"] = "other"

    with pytest.raises(ValueError, match="tenant does not match"):
        GovernanceBundleImporter(
            PostgresDatasetRegistry(postgres_dsn), PostgresEvidenceStore(postgres_dsn), verifier=VERIFIER
        ).import_outcome(
            governed_outcome(document)
        )


def test_importer_rejects_unsigned_bundle(postgres_dsn) -> None:
    outcome = governed_outcome(bundle())
    payload = json.loads(outcome.envelope.extra_attributes)
    payload[EVIDENCE_KEY].pop("attestation")
    outcome = replace(
        outcome,
        envelope=replace(
            outcome.envelope,
            extra_attributes=json.dumps(payload).encode("utf-8"),
        ),
    )

    with pytest.raises(ValueError, match="requires an attestation"):
        GovernanceBundleImporter(
            PostgresDatasetRegistry(postgres_dsn), PostgresEvidenceStore(postgres_dsn), verifier=VERIFIER
        ).import_outcome(outcome)


def test_importer_rejects_unconfigured_evidence_uri(postgres_dsn) -> None:
    outcome = governed_outcome(bundle())
    payload = {
        EVIDENCE_KEY: {
            "schema_version": "1.0.0",
            "transport": "URI",
            "evidence_uri": "s3://governance/evidence/native-1.json",
        }
    }
    outcome = replace(
        outcome,
        envelope=replace(
            outcome.envelope,
            extra_attributes=json.dumps(payload).encode("utf-8"),
        ),
    )

    with pytest.raises(ValueError, match="URI resolver is not configured"):
        GovernanceBundleImporter(
            PostgresDatasetRegistry(postgres_dsn), PostgresEvidenceStore(postgres_dsn), verifier=VERIFIER
        ).import_outcome(outcome)


def test_importer_categorizes_missing_remote_attestation(postgres_dsn) -> None:
    class Resolver:
        def read_json(self, uri):
            return bundle()

    outcome = governed_outcome(bundle())
    payload = {
        EVIDENCE_KEY: {
            "schema_version": "1.0.0",
            "transport": "URI",
            "evidence_uri": "s3://governance/evidence/native-1.json",
        }
    }
    outcome = replace(
        outcome,
        envelope=replace(
            outcome.envelope,
            extra_attributes=json.dumps(payload).encode("utf-8"),
        ),
    )

    with pytest.raises(RemoteAttestationMissing, match="did not produce signed"):
        GovernanceBundleImporter(
            PostgresDatasetRegistry(postgres_dsn),
            PostgresEvidenceStore(postgres_dsn),
            Resolver(),
            VERIFIER,
        ).import_outcome(outcome)


def test_importer_rejects_evidence_outside_outcome_correlation(postgres_dsn) -> None:
    document = bundle()
    document["evidence_events"][0]["correlation_id"] = (
        "33333333-3333-4333-8333-333333333333"
    )

    with pytest.raises(ValueError, match="correlation does not match"):
        GovernanceBundleImporter(
            PostgresDatasetRegistry(postgres_dsn), PostgresEvidenceStore(postgres_dsn), verifier=VERIFIER
        ).import_outcome(governed_outcome(document))


def test_importer_rejects_tampered_signed_bundle(postgres_dsn) -> None:
    document = bundle()
    outcome = governed_outcome(document)
    document["native_run_id"] = "tampered-run"
    payload = json.loads(outcome.envelope.extra_attributes)
    payload[EVIDENCE_KEY]["bundle"] = document
    outcome = replace(
        outcome,
        envelope=replace(
            outcome.envelope,
            extra_attributes=json.dumps(payload).encode("utf-8"),
        ),
    )

    with pytest.raises(ValueError, match="signature is invalid"):
        GovernanceBundleImporter(
            PostgresDatasetRegistry(postgres_dsn), PostgresEvidenceStore(postgres_dsn), verifier=VERIFIER
        ).import_outcome(outcome)


def test_importer_rejects_signature_from_different_source(postgres_dsn) -> None:
    outcome = governed_outcome(bundle())
    outcome = replace(
        outcome,
        envelope=replace(outcome.envelope, source="other-agent"),
    )

    with pytest.raises(ValueError, match="does not match outcome source"):
        GovernanceBundleImporter(
            PostgresDatasetRegistry(postgres_dsn), PostgresEvidenceStore(postgres_dsn), verifier=VERIFIER
        ).import_outcome(outcome)


def test_importer_resolves_managed_evidence_uri(postgres_dsn) -> None:
    datasets = PostgresDatasetRegistry(postgres_dsn)
    datasets.register(
        Dataset(
            dataset_id="finance.daily-ledger",
            tenant_id="xogta",
            project_id="finance",
            name="Daily ledger",
            owner_id="finance-owner",
            steward_id="finance-steward",
            created_at=NOW,
            updated_at=NOW,
        )
    )

    class Resolver:
        def read_json(self, uri):
            assert uri == "s3://governance/evidence/native-1.json"
            document = bundle()
            return {"bundle": document, "attestation": SIGNER.sign(document)}

    outcome = governed_outcome(bundle())
    uri_payload = {
        EVIDENCE_KEY: {
            "schema_version": "1.0.0",
            "transport": "URI",
            "evidence_uri": "s3://governance/evidence/native-1.json",
        }
    }
    outcome = replace(
        outcome,
        envelope=replace(
            outcome.envelope,
            extra_attributes=json.dumps(uri_payload).encode("utf-8"),
        ),
    )
    evidence = PostgresEvidenceStore(postgres_dsn)

    assert GovernanceBundleImporter(
        datasets, evidence, Resolver(), VERIFIER
    ).import_outcome(outcome)
    assert evidence.get_event("finance", "native-1:transform").native_run_id == "native-1"


def governed_outcome(document) -> Outcome:
    return Outcome(
        envelope=Envelope(
            message_id="11111111-1111-4111-8111-111111111111",
            correlation_id="22222222-2222-4222-8222-222222222222",
            message_type=MessageType.OUTCOME_FINAL,
            timestamp=NOW,
            source="finance-agent",
            target="master.outcome-consumer",
            project_id="finance",
            tenant_id="xogta",
            extra_attributes=json.dumps(
                {
                    EVIDENCE_KEY: {
                        "schema_version": "1.0.0",
                        "bundle": document,
                        "attestation": SIGNER.sign(document),
                    }
                }
            ).encode("utf-8"),
        ),
        job_id="daily-ledger",
        run_id="agent-run-1",
        status=OutcomeStatus.SUCCESS,
    )


def bundle():
    timestamp = NOW.isoformat()
    return {
        "schema_version": "1.1.0",
        "project_id": "finance",
        "dataset_id": "finance.daily-ledger",
        "native_run_id": "native-1",
        "artifacts": [
            {
                "artifact_id": "native-1:manifest",
                "tenant_id": "xogta",
                "kind": "run_manifest",
                "uri": "file:///evidence/native-1/manifest.json",
                "media_type": "application/json",
                "digest_algorithm": "SHA256",
                "digest_value": "abc123",
                "producer_run_id": "native-1",
                "retention_class": "audit-7y",
                "created_at": timestamp,
                "size_bytes": 42,
                "classification": "INTERNAL",
            }
        ],
        "dataset_versions": [
            {
                "dataset_version_id": "daily-ledger:v1",
                "tenant_id": "xogta",
                "producer_run_id": "native-1",
                "schema_fingerprint": "schema-1",
                "definition_version": "ledger-v7",
                "created_at": timestamp,
            }
        ],
        "evidence_events": [
            {
                "event_id": "native-1:transform",
                "tenant_id": "xogta",
                "correlation_id": "22222222-2222-4222-8222-222222222222",
                "component_name": "etl-engine",
                "component_version": "2.4.0",
                "container_image_digest": "sha256:" + "a" * 64,
                "native_run_id": "native-1",
                "environment_id": "prod-eks",
                "identity_audit_handle": "irsa:finance-runner",
                "operation_type": "TRANSFORM",
                "status": "SUCCEEDED",
                "input_artifact_ids": [],
                "output_artifact_ids": ["native-1:manifest"],
                "consumed_dataset_version_ids": [],
                "produced_dataset_version_ids": ["daily-ledger:v1"],
                "native_manifest_artifact_id": "native-1:manifest",
                "occurred_at": timestamp,
            }
        ],
        "openlineage_events": [
            {
                "eventTime": timestamp,
                "eventType": "COMPLETE",
                "run": {"runId": "native-1", "facets": {}},
                "job": {"namespace": "finance", "name": "daily-ledger", "facets": {}},
                "inputs": [],
                "outputs": [],
                "producer": "https://xogtatech.com/openlineage/etl-engine/",
                "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
            }
        ],
    }