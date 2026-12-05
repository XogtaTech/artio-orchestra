from dataclasses import replace
from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from artio_orchestra_core import Dataset, DatasetLifecycleState, DatasetVersion
from artio_orchestra_master.api import create_api
from artio_orchestra_master.audit import PostgresAuditStore
from artio_orchestra_master.dataset_registry import PostgresDatasetRegistry
from artio_orchestra_master.evidence_store import PostgresEvidenceStore


NOW = datetime(2026, 7, 31, 12, 0, tzinfo=timezone.utc)


def dataset() -> Dataset:
    return Dataset(
        dataset_id="finance.ledger",
        tenant_id="xogta",
        project_id="finance",
        name="Finance ledger",
        owner_id="finance-owner",
        steward_id="finance-data",
        created_at=NOW,
        updated_at=NOW,
        retention_days=2555,
        tags=["finance", "authoritative"],
    )


def version() -> DatasetVersion:
    return DatasetVersion(
        dataset_version_id="finance.ledger:2026-07-31",
        dataset_id="finance.ledger",
        tenant_id="xogta",
        project_id="finance",
        producer_run_id="run-1",
        schema_fingerprint="sha256:abc",
        definition_version="git:abc123",
        created_at=NOW,
    )


def headers(project_id: str = "finance"):
    return {
        "X-Artio-Orchestra-Project-ID": project_id,
        "X-Artio-Orchestra-Operator-ID": "rajesh",
        "X-Artio-Orchestra-Operator-Roles": "artio-orchestra-admins",
    }


def payload():
    return {
        "dataset_id": "finance.ledger",
        "tenant_id": "xogta",
        "name": "Finance ledger",
        "owner_id": "finance-owner",
        "steward_id": "finance-data",
        "retention_days": 2555,
        "tags": ["finance", "authoritative"],
    }


def test_dataset_registry_versions_metadata_and_keeps_produced_versions_immutable(postgres_dsn) -> None:
    registry = PostgresDatasetRegistry(postgres_dsn)
    original = registry.register(dataset())

    updated = registry.update(
        replace(
            original,
            lifecycle_state=DatasetLifecycleState.ACTIVE,
            updated_at=NOW,
        ),
        expected_version=1,
    )
    assert updated.version == 2
    assert updated.lifecycle_state is DatasetLifecycleState.ACTIVE

    with pytest.raises(ValueError, match="dataset version conflict"):
        registry.update(updated, expected_version=1)

    produced = registry.record_version(version())
    assert registry.record_version(produced) == produced
    assert registry.list_versions("finance", "finance.ledger") == [produced]

    with pytest.raises(ValueError, match="already exists"):
        registry.record_version(replace(produced, schema_fingerprint="sha256:different"))

    assert registry.list_for_project("another-project") == []


def test_dataset_api_is_project_scoped_versioned_and_operator_audited(postgres_dsn) -> None:
    registry = PostgresDatasetRegistry(postgres_dsn)
    audits = PostgresAuditStore(postgres_dsn)
    client = TestClient(create_api(datasets=registry, audits=audits))
    collection = "/projects/finance/datasets"

    created = client.post(collection, headers=headers(), json=payload())
    assert created.status_code == 201
    assert created.json()["version"] == 1
    assert created.json()["project_id"] == "finance"

    assert client.get(collection, headers=headers()).json() == [created.json()]
    assert client.get(collection, headers=headers("other")).status_code == 403
    assert client.get(
        "/projects/other/datasets/finance.ledger",
        headers=headers("other"),
    ).status_code == 404

    updated_payload = payload()
    updated_payload["lifecycle_state"] = "ACTIVE"
    updated = client.put(
        collection + "/finance.ledger?expected_version=1",
        headers=headers(),
        json=updated_payload,
    )
    assert updated.status_code == 200
    assert updated.json()["version"] == 2
    assert updated.json()["lifecycle_state"] == "ACTIVE"

    stale = client.put(
        collection + "/finance.ledger?expected_version=1",
        headers=headers(),
        json=updated_payload,
    )
    assert stale.status_code == 409

    version_payload = {
        "dataset_version_id": "finance.ledger:2026-07-31",
        "tenant_id": "xogta",
        "producer_run_id": "run-1",
        "schema_fingerprint": "sha256:abc",
        "definition_version": "git:abc123",
        "created_at": NOW.isoformat(),
    }
    produced = client.post(
        collection + "/finance.ledger/versions",
        headers=headers(),
        json=version_payload,
    )
    assert produced.status_code == 201
    assert produced.json()["dataset_id"] == "finance.ledger"
    assert client.get(
        collection + "/finance.ledger/versions",
        headers=headers(),
    ).json() == [produced.json()]

    mutation_paths = {record.path for record in audits.list_for_project("finance")}
    assert collection in mutation_paths
    assert collection + "/finance.ledger" in mutation_paths
    assert collection + "/finance.ledger/versions" in mutation_paths


def test_evidence_api_requires_registered_artifacts_and_dataset_versions(postgres_dsn) -> None:
    datasets = PostgresDatasetRegistry(postgres_dsn)
    evidence = PostgresEvidenceStore(postgres_dsn)
    audits = PostgresAuditStore(postgres_dsn)
    client = TestClient(create_api(datasets=datasets, evidence=evidence, audits=audits))

    assert client.post(
        "/projects/finance/datasets",
        headers=headers(),
        json=payload(),
    ).status_code == 201
    assert client.post(
        "/projects/finance/datasets/finance.ledger/versions",
        headers=headers(),
        json={
            "dataset_version_id": "finance.ledger:2026-07-31",
            "tenant_id": "xogta",
            "producer_run_id": "run-1",
            "schema_fingerprint": "sha256:schema",
            "definition_version": "git:abc123",
            "created_at": NOW.isoformat(),
        },
    ).status_code == 201

    artifact_path = "/projects/finance/governance/artifacts"
    artifact = client.post(
        artifact_path,
        headers=headers(),
        json={
            "artifact_id": "manifest-1",
            "tenant_id": "xogta",
            "kind": "parquet_manifest",
            "uri": "s3://evidence/manifest-1.json",
            "media_type": "application/json",
            "digest_algorithm": "SHA256",
            "digest_value": "abc",
            "producer_run_id": "run-1",
            "retention_class": "audit-7y",
            "created_at": NOW.isoformat(),
        },
    )
    assert artifact.status_code == 201

    evidence_path = "/projects/finance/governance/evidence"
    event_payload = {
        "event_id": "event-1",
        "tenant_id": "xogta",
        "correlation_id": "correlation-1",
        "component_name": "pullparq",
        "component_version": "0.1.0",
        "container_image_digest": "sha256:" + "a" * 64,
        "native_run_id": "run-1",
        "environment_id": "onprem-prod",
        "identity_audit_handle": "sha256:identity",
        "operation_type": "EXTRACT",
        "status": "SUCCEEDED",
        "output_artifact_ids": ["manifest-1"],
        "produced_dataset_version_ids": ["finance.ledger:2026-07-31"],
        "native_manifest_artifact_id": "manifest-1",
        "occurred_at": NOW.isoformat(),
    }
    accepted = client.post(evidence_path, headers=headers(), json=event_payload)
    assert accepted.status_code == 201

    queried = client.get(
        evidence_path + "?correlation_id=correlation-1",
        headers=headers(),
    )
    assert queried.json() == [accepted.json()]

    rejected = dict(event_payload)
    rejected["event_id"] = "event-2"
    rejected["produced_dataset_version_ids"] = ["unknown-version"]
    response = client.post(evidence_path, headers=headers(), json=rejected)
    assert response.status_code == 409
    assert "unknown dataset version" in response.json()["detail"]

    mutation_paths = {record.path for record in audits.list_for_project("finance")}
    assert artifact_path in mutation_paths
    assert evidence_path in mutation_paths


def test_openlineage_api_preserves_standard_events_and_facets(postgres_dsn) -> None:
    evidence = PostgresEvidenceStore(postgres_dsn)
    audits = PostgresAuditStore(postgres_dsn)
    client = TestClient(create_api(evidence=evidence, audits=audits))
    path = "/projects/finance/governance/openlineage"
    run_id = "019535d9-3df7-4a3d-8d2e-95c62f3cbe1a"
    schema_facet = {
        "_producer": "https://xogtatech.com/openlineage/parq/0.1.0",
        "_schemaURL": "https://openlineage.io/spec/facets/1-1-1/SchemaDatasetFacet.json",
        "fields": [{"name": "CUSTOMER_ID", "type": "bigint"}],
    }
    start = {
        "eventTime": NOW.isoformat(),
        "eventType": "START",
        "run": {"runId": run_id, "facets": {"custom": {"value": "kept"}}},
        "job": {
            "namespace": "urn:xogta:job:xogta:finance",
            "name": "customer",
            "facets": {},
        },
        "inputs": [{
            "namespace": "db2://prod.example/CORE",
            "name": "APP.CUSTOMER",
            "facets": {"schema": schema_facet},
        }],
        "outputs": [{
            "namespace": "https://catalog.example",
            "name": "raw.customer",
            "facets": {"schema": schema_facet},
        }],
        "producer": "https://xogtatech.com/openlineage/parq/0.1.0",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
        "customTopLevel": {"retained": True},
    }
    accepted = client.post(path, headers=headers(), json=start)
    assert accepted.status_code == 201
    assert accepted.json()["run"]["facets"]["custom"] == {"value": "kept"}
    assert accepted.json()["customTopLevel"] == {"retained": True}
    assert accepted.json()["outputs"][0]["facets"]["schema"] == schema_facet

    replayed = client.post(path, headers=headers(), json=start)
    assert replayed.status_code == 201
    assert replayed.json() == accepted.json()

    complete = dict(start)
    complete["eventTime"] = (NOW + timedelta(seconds=1)).isoformat()
    complete["eventType"] = "COMPLETE"
    assert client.post(path, headers=headers(), json=complete).status_code == 201

    queried = client.get(path + "?run_id=" + run_id, headers=headers())
    assert queried.status_code == 200
    assert [event["eventType"] for event in queried.json()] == ["START", "COMPLETE"]
    by_job = client.get(
        path + "?job_namespace=urn%3Axogta%3Ajob%3Axogta%3Afinance&job_name=customer",
        headers=headers(),
    )
    assert len(by_job.json()) == 2

    invalid = dict(start)
    invalid["run"] = {"runId": "not-a-uuid", "facets": {}}
    assert client.post(path, headers=headers(), json=invalid).status_code == 422
    assert path in {record.path for record in audits.list_for_project("finance")}


def test_ocds_profile_requires_governed_dataset_and_mapping_evidence(postgres_dsn) -> None:
    datasets = PostgresDatasetRegistry(postgres_dsn)
    evidence = PostgresEvidenceStore(postgres_dsn)
    audits = PostgresAuditStore(postgres_dsn)
    client = TestClient(create_api(datasets=datasets, evidence=evidence, audits=audits))

    dataset_payload = payload()
    dataset_payload["dataset_id"] = "procurement.contracts"
    dataset_payload["name"] = "Procurement contracts"
    dataset_payload["domain_profile"] = "ocds"
    assert client.post(
        "/projects/finance/datasets",
        headers=headers(),
        json=dataset_payload,
    ).status_code == 201

    artifact_path = "/projects/finance/governance/artifacts"
    for artifact_id, uri in (
        ("ocds-field-map-v1", "s3://evidence/ocds-field-map-v1.json"),
        ("ocds-codelist-map-v1", "s3://evidence/ocds-codelist-map-v1.json"),
    ):
        assert client.post(
            artifact_path,
            headers=headers(),
            json={
                "artifact_id": artifact_id,
                "tenant_id": "xogta",
                "kind": "ocds_mapping",
                "uri": uri,
                "media_type": "application/json",
                "digest_algorithm": "SHA256",
                "digest_value": artifact_id + "-digest",
                "producer_run_id": "mapping-approval-1",
                "retention_class": "permanent",
                "created_at": NOW.isoformat(),
            },
        ).status_code == 201

    profile_path = "/projects/finance/datasets/procurement.contracts/ocds-profile"
    profile_payload = {
        "tenant_id": "xogta",
        "ocds_version": "1.1",
        "publisher_name": "Example Procurement Authority",
        "publisher_uri": "https://procurement.example.gov",
        "ocid_prefix": "ocds-abcd12",
        "publication_policy_uri": "https://procurement.example.gov/open-data-policy",
        "license_id": "CC-BY-4.0",
        "field_mapping_artifact_id": "ocds-field-map-v1",
        "codelist_mapping_artifact_id": "ocds-codelist-map-v1",
        "extension_urls": [
            "https://extensions.open-contracting.org/en/extensions/pagination/1.1/"
        ],
    }
    created = client.post(profile_path, headers=headers(), json=profile_payload)
    assert created.status_code == 201
    assert created.json()["version"] == 1
    assert client.get(profile_path, headers=headers()).json() == created.json()

    profile_payload["base_language"] = "fr"
    updated = client.put(
        profile_path + "?expected_version=1",
        headers=headers(),
        json=profile_payload,
    )
    assert updated.status_code == 200
    assert updated.json()["version"] == 2
    assert updated.json()["base_language"] == "fr"

    invalid = dict(profile_payload)
    invalid["field_mapping_artifact_id"] = "missing-map"
    rejected = client.put(
        profile_path + "?expected_version=2",
        headers=headers(),
        json=invalid,
    )
    assert rejected.status_code == 404

    assert profile_path in {
        record.path for record in audits.list_for_project("finance")
    }