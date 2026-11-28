from datetime import datetime, timedelta, timezone

import pytest

from artio_orchestra_core import (
    ArtifactReference,
    Dataset,
    DatasetVersion,
    DigestAlgorithm,
    EvidenceEvent,
    EvidenceStatus,
    OperationType,
    OcdsPublicationProfile,
)


NOW = datetime(2026, 7, 31, 12, 0, tzinfo=timezone.utc)


def test_dataset_requires_governance_ownership_and_valid_retention() -> None:
    with pytest.raises(ValueError, match="owner_id must be a non-empty string"):
        Dataset(
            dataset_id="finance.ledger",
            tenant_id="xogta",
            project_id="finance",
            name="Ledger",
            owner_id="",
            steward_id="finance-data",
            created_at=NOW,
            updated_at=NOW,
        )

    with pytest.raises(ValueError, match="retention_days must be positive"):
        Dataset(
            dataset_id="finance.ledger",
            tenant_id="xogta",
            project_id="finance",
            name="Ledger",
            owner_id="finance-owner",
            steward_id="finance-data",
            created_at=NOW,
            updated_at=NOW,
            retention_days=0,
        )


def test_dataset_version_enforces_utc_and_ordered_source_window() -> None:
    with pytest.raises(ValueError, match="source_window_start cannot follow"):
        DatasetVersion(
            dataset_version_id="finance.ledger:2026-07-31",
            dataset_id="finance.ledger",
            tenant_id="xogta",
            project_id="finance",
            producer_run_id="run-1",
            schema_fingerprint="sha256:abc",
            definition_version="git:abc123",
            created_at=NOW,
            source_window_start=NOW,
            source_window_end=NOW - timedelta(hours=1),
        )


def test_artifact_reference_rejects_credentials_and_invalid_size() -> None:
    values = dict(
        artifact_id="manifest-1",
        tenant_id="xogta",
        project_id="finance",
        kind="parquet_manifest",
        uri="s3://evidence/manifests/manifest-1.json",
        media_type="application/json",
        digest_algorithm=DigestAlgorithm.SHA256,
        digest_value="abc",
        producer_run_id="run-1",
        retention_class="audit-7y",
        created_at=NOW,
    )
    with pytest.raises(ValueError, match="embedded credentials"):
        ArtifactReference(**{**values, "uri": "https://user:secret@example.test/evidence"})
    with pytest.raises(ValueError, match="size_bytes cannot be negative"):
        ArtifactReference(**values, size_bytes=-1)


def test_failed_evidence_requires_sanitized_error_classification() -> None:
    values = dict(
        event_id="event-1",
        tenant_id="xogta",
        project_id="finance",
        correlation_id="correlation-1",
        component_name="pullparq",
        component_version="0.1.0",
        container_image_digest="sha256:" + "a" * 64,
        native_run_id="run-1",
        environment_id="onprem-prod",
        identity_audit_handle="sha256:identity",
        operation_type=OperationType.EXTRACT,
        status=EvidenceStatus.FAILED,
        occurred_at=NOW,
    )
    with pytest.raises(ValueError, match="failed evidence requires error_code"):
        EvidenceEvent(**values)

    event = EvidenceEvent(
        **values,
        error_code="SOURCE_TIMEOUT",
        error_category="SOURCE",
        retryable=True,
    )
    assert event.retryable is True


def test_ocds_profile_pins_version_identity_mappings_and_access() -> None:
    values = dict(
        dataset_id="procurement.contracts",
        tenant_id="xogta",
        project_id="procurement",
        ocds_version="1.1",
        publisher_name="Example Procurement Authority",
        publisher_uri="https://procurement.example.gov",
        ocid_prefix="ocds-abcd12",
        publication_policy_uri="https://procurement.example.gov/open-data-policy",
        license_id="CC-BY-4.0",
        field_mapping_artifact_id="ocds-field-map-v1",
        codelist_mapping_artifact_id="ocds-codelist-map-v1",
        created_at=NOW,
        updated_at=NOW,
    )
    profile = OcdsPublicationProfile(**values)
    assert profile.record_packages

    with pytest.raises(ValueError, match="pin an exact"):
        OcdsPublicationProfile(**{**values, "ocds_version": "latest"})
    with pytest.raises(ValueError, match="registered OCDS prefix"):
        OcdsPublicationProfile(**{**values, "ocid_prefix": "local"})
    with pytest.raises(ValueError, match="credential-free HTTPS"):
        OcdsPublicationProfile(**{**values, "publisher_uri": "http://example.test"})

    with pytest.raises(ValueError, match="created_at must be timezone-aware"):
        DatasetVersion(
            dataset_version_id="finance.ledger:2026-07-31",
            dataset_id="finance.ledger",
            tenant_id="xogta",
            project_id="finance",
            producer_run_id="run-1",
            schema_fingerprint="sha256:abc",
            definition_version="git:abc123",
            created_at=datetime(2026, 7, 31, 12, 0),
        )