import json
from datetime import datetime, timezone
from typing import Any, Mapping, Optional

from .governance_bundle import parse_bundle

from artio_orchestra_core import (
    ArtifactReference,
    DatasetVersion,
    DigestAlgorithm,
    EvidenceEvent,
    EvidenceStatus,
    OperationType,
    Outcome,
    SignedBundle,
)
from artio_orchestra_core.outcome_attributes import EVIDENCE_KEY as EVIDENCE_KEY


HANDOFF_SCHEMA_VERSION = "1.0.0"


class GovernanceEvidenceRejected(ValueError):
    pass


class RemoteAttestationMissing(GovernanceEvidenceRejected):
    pass


class GovernanceBundleImporter:
    def __init__(self, datasets, evidence, uri_resolver=None, verifier=None) -> None:
        self._datasets = datasets
        self._evidence = evidence
        self._uri_resolver = uri_resolver
        self._verifier = verifier

    def import_outcome(self, outcome: Outcome) -> bool:
        return self.import_outcome_bundle(outcome) is not None

    def import_outcome_bundle(self, outcome: Outcome) -> Optional[Mapping[str, Any]]:
        """Verify and import the evidence an outcome carries, and return the
        bundle; None when it carries none."""
        payload = outcome.envelope.extra_attributes
        if not payload:
            return None
        try:
            document = json.loads(payload)
        except (UnicodeDecodeError, json.JSONDecodeError):
            return None
        if not isinstance(document, dict) or EVIDENCE_KEY not in document:
            return None
        try:
            handoff = _mapping(document[EVIDENCE_KEY], EVIDENCE_KEY)
            if handoff.get("schema_version") != HANDOFF_SCHEMA_VERSION:
                raise ValueError("unsupported governance handoff schema_version")
            bundle_value = handoff.get("bundle")
            attestation = handoff.get("attestation")
            if bundle_value is None:
                if handoff.get("transport") != "URI":
                    raise ValueError(
                        "governance handoff requires an inline bundle or URI transport"
                    )
                evidence_uri = _text(handoff, "evidence_uri")
                if self._uri_resolver is None:
                    raise ValueError("governance evidence URI resolver is not configured")
                resolved = self._uri_resolver.read_json(evidence_uri)
                if isinstance(resolved, dict) and "bundle" in resolved:
                    bundle_value = resolved.get("bundle")
                    attestation = resolved.get("attestation", attestation)
                else:
                    bundle_value = resolved
                if attestation is None:
                    raise RemoteAttestationMissing(
                        "managed runtime did not produce signed governance evidence"
                    )
            bundle = _mapping(bundle_value, "governance bundle")
            if self._verifier is None:
                raise ValueError("governance evidence verifier is not configured")
            verified = self._verifier.verify(bundle, attestation, outcome.envelope.source)
            self._import_bundle(outcome, bundle)
            # Last, so that only a bundle that was accepted has a signature on
            # record. A failure here leaves the outcome unacknowledged; its
            # retry repeats the import, which is idempotent, and records it.
            self._evidence.record_signed_bundle(SignedBundle.from_attestation(
                verified,
                project_id=outcome.envelope.project_id,
                tenant_id=outcome.envelope.tenant_id,
                run_id=outcome.run_id,
                attempt_id=outcome.attempt_id or "",
                correlation_id=outcome.envelope.correlation_id,
                native_run_id=bundle["native_run_id"],
                agent_id=outcome.envelope.source,
                recorded_at=datetime.now(timezone.utc).isoformat(),
            ))
            return bundle
        except GovernanceEvidenceRejected:
            raise
        except (KeyError, TypeError, ValueError) as error:
            raise GovernanceEvidenceRejected(str(error)) from error

    def _import_bundle(self, outcome: Outcome, bundle: Mapping[str, Any]) -> None:
        bundle = parse_bundle(
            bundle, expected_correlation_id=outcome.envelope.correlation_id
        ).to_dict()
        project_id = _text(bundle, "project_id")
        dataset_id = _text(bundle, "dataset_id")
        native_run_id = _text(bundle, "native_run_id")
        if project_id != outcome.envelope.project_id:
            raise ValueError("governance bundle project does not match outcome")
        evidence_events = _items(bundle, "evidence_events")
        for item in evidence_events:
            if _text(item, "correlation_id") != outcome.envelope.correlation_id:
                raise ValueError(
                    "governance evidence correlation does not match outcome"
                )

        for item in _items(bundle, "artifacts"):
            artifact = ArtifactReference(
                project_id=project_id,
                artifact_id=_text(item, "artifact_id"),
                tenant_id=_tenant(item, outcome),
                kind=_text(item, "kind"),
                uri=_text(item, "uri"),
                media_type=_text(item, "media_type"),
                digest_algorithm=DigestAlgorithm(_text(item, "digest_algorithm")),
                digest_value=_text(item, "digest_value"),
                producer_run_id=_producer_run(item, native_run_id),
                retention_class=_text(item, "retention_class"),
                created_at=_timestamp(item, "created_at"),
                size_bytes=item.get("size_bytes"),
                schema_fingerprint=_optional_text(item, "schema_fingerprint"),
                classification=_optional_text(item, "classification") or "INTERNAL",
            )
            self._evidence.register_artifact(artifact)

        for item in _items(bundle, "dataset_versions"):
            version = DatasetVersion(
                project_id=project_id,
                dataset_id=dataset_id,
                dataset_version_id=_text(item, "dataset_version_id"),
                tenant_id=_tenant(item, outcome),
                producer_run_id=_producer_run(item, native_run_id),
                schema_fingerprint=_text(item, "schema_fingerprint"),
                definition_version=_text(item, "definition_version"),
                created_at=_timestamp(item, "created_at"),
                source_window_start=_optional_timestamp(item, "source_window_start"),
                source_window_end=_optional_timestamp(item, "source_window_end"),
            )
            self._datasets.record_version(version)

        for item in evidence_events:
            correlation_id = _text(item, "correlation_id")
            event = EvidenceEvent(
                project_id=project_id,
                event_id=_text(item, "event_id"),
                tenant_id=_tenant(item, outcome),
                correlation_id=correlation_id,
                causation_id=_optional_text(item, "causation_id"),
                trace_id=_optional_text(item, "trace_id"),
                component_name=_text(item, "component_name"),
                component_version=_text(item, "component_version"),
                container_image_digest=_text(item, "container_image_digest"),
                native_run_id=_producer_run(item, native_run_id, "native_run_id"),
                environment_id=_text(item, "environment_id"),
                schedule_instance_id=(
                    _optional_text(item, "schedule_instance_id")
                    or outcome.schedule_instance_id
                ),
                attempt_id=_optional_text(item, "attempt_id") or outcome.attempt_id,
                attempt_number=item.get("attempt_number", outcome.attempt_number),
                parent_attempt_id=(
                    _optional_text(item, "parent_attempt_id")
                    or outcome.parent_attempt_id
                ),
                identity_audit_handle=_text(item, "identity_audit_handle"),
                operation_type=OperationType(_text(item, "operation_type")),
                status=EvidenceStatus(_text(item, "status")),
                occurred_at=_timestamp(item, "occurred_at"),
                input_artifact_ids=_text_list(item, "input_artifact_ids"),
                output_artifact_ids=_text_list(item, "output_artifact_ids"),
                consumed_dataset_version_ids=_text_list(
                    item, "consumed_dataset_version_ids"
                ),
                produced_dataset_version_ids=_text_list(
                    item, "produced_dataset_version_ids"
                ),
                native_manifest_artifact_id=_optional_text(
                    item, "native_manifest_artifact_id"
                ),
                error_code=_optional_text(item, "error_code"),
                error_category=_optional_text(item, "error_category"),
                retryable=item.get("retryable"),
            )
            self._evidence.append_event(event, self._datasets)

        for event in _items(bundle, "openlineage_events"):
            self._evidence.append_openlineage_event(project_id, dict(event))


def _mapping(value: object, name: str) -> Mapping[str, Any]:
    if not isinstance(value, dict):
        raise ValueError("{} must be a JSON object".format(name))
    return value


def _items(document: Mapping[str, Any], name: str):
    value = document.get(name, [])
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise ValueError("governance bundle {} must be an array of objects".format(name))
    return value


def _text(document: Mapping[str, Any], name: str) -> str:
    value = document.get(name)
    if not isinstance(value, str) or not value.strip():
        raise ValueError("governance bundle requires {}".format(name))
    return value.strip()


def _optional_text(document: Mapping[str, Any], name: str) -> Optional[str]:
    value = document.get(name)
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("governance bundle {} must be a non-empty string".format(name))
    return value.strip()


def _tenant(document: Mapping[str, Any], outcome: Outcome) -> str:
    tenant_id = _text(document, "tenant_id")
    if tenant_id != outcome.envelope.tenant_id:
        raise ValueError("governance bundle tenant does not match outcome")
    return tenant_id


def _producer_run(
    document: Mapping[str, Any], native_run_id: str, name: str = "producer_run_id"
) -> str:
    value = _text(document, name)
    if value != native_run_id:
        raise ValueError("governance bundle {} does not match native_run_id".format(name))
    return value


def _timestamp(document: Mapping[str, Any], name: str) -> datetime:
    value = _text(document, name)
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("governance bundle {} is not an ISO timestamp".format(name)) from error
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError("governance bundle {} must be timezone-aware".format(name))
    return parsed


def _optional_timestamp(
    document: Mapping[str, Any], name: str
) -> Optional[datetime]:
    if document.get(name) is None:
        return None
    return _timestamp(document, name)


def _text_list(document: Mapping[str, Any], name: str):
    value = document.get(name, [])
    if not isinstance(value, list) or any(
        not isinstance(item, str) or not item.strip() for item in value
    ):
        raise ValueError("governance bundle {} must be an array of strings".format(name))
    return value