import json
import os
import re
import shutil
from base64 import b64encode
from dataclasses import dataclass, replace
from pathlib import Path
from tempfile import mkdtemp
from types import MappingProxyType
from typing import Mapping, Optional, Tuple
from urllib.parse import urlparse

from artio_orchestra_core import ExecutionMode
from artio_orchestra_core.outcome_attributes import EVIDENCE_KEY
from artio_orchestra_identity.own_link import attributes_json

from artio_orchestra_agent.generic_dag import ExecutionPlan
from artio_orchestra_agent.run_state import RUN_STATE_KEY


GOVERNANCE_KEY = "artio_orchestra_governance"
HANDOFF_SCHEMA_VERSION = "1.0.0"
BUNDLE_SCHEMA_VERSION = "1.1.0"


@dataclass(frozen=True)
class GovernanceHandoff:
    context_path: Path
    evidence_path: Path
    evidence_uri: Optional[str] = None

    def cleanup(self) -> None:
        shutil.rmtree(self.context_path.parent, ignore_errors=True)


class GovernanceHandoffManager:
    def __init__(self, spool_root: Optional[Path] = None) -> None:
        self._spool_root = spool_root

    def prepare_local(
        self, plan: ExecutionPlan
    ) -> Tuple[ExecutionPlan, Optional[GovernanceHandoff]]:
        specification = _governance_specification(plan.extra_attributes)
        if specification is None:
            return plan, None
        if plan.execution_mode is not ExecutionMode.LOCAL_POD:
            raise ValueError("filesystem governance handoff requires LOCAL_POD execution")

        context = _context(plan, specification)
        context_argument = specification.get("context_argument", "--artio-orchestra-context")
        evidence_argument = specification.get("evidence_argument", "--evidence-out")
        _require_argument_name("context_argument", context_argument)
        _require_argument_name("evidence_argument", evidence_argument)
        reserved = {context_argument, evidence_argument}
        if any(argument in reserved for argument in plan.args):
            raise ValueError("governance handoff arguments are reserved by Artio Orchestra")
        evidence_uri = None
        if specification.get("evidence_uri") is not None:
            evidence_uri = _durable_uri(specification, "evidence_uri")
        directory = Path(
            mkdtemp(
                prefix="artio-orchestra-governance-{}-".format(plan.message_id),
                dir=self._spool_root,
            )
        )
        # nosemgrep: python.lang.security.audit.insecure-file-permissions.insecure-file-permissions -- sets mode 0700 (owner only); the rule flags every os.chmod
        os.chmod(directory, 0o700)
        context_path = directory / "context.json"
        evidence_path = directory / "evidence.json"
        descriptor = os.open(context_path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w", encoding="utf-8") as stream:
            json.dump(context, stream, separators=(",", ":"), sort_keys=True)
            stream.write("\n")

        environment = dict(plan.environment)
        environment["ARTIO_ORCHESTRA_GOVERNANCE_HANDOFF"] = json.dumps(
            {
                "schema_version": HANDOFF_SCHEMA_VERSION,
                "transport": "FILE",
                "context": str(context_path),
                "evidence": str(evidence_path),
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        prepared = replace(
            plan,
            args=(*plan.args, context_argument, str(context_path), evidence_argument, str(evidence_path)),
            environment=MappingProxyType(environment),
            private_paths=(*plan.private_paths, str(directory)),
        )
        return prepared, GovernanceHandoff(context_path, evidence_path, evidence_uri)

    def prepare_remote(self, plan: ExecutionPlan) -> bytes:
        specification = _governance_specification(plan.extra_attributes)
        if specification is None:
            return plan.extra_attributes
        if plan.execution_mode is not ExecutionMode.REMOTE:
            raise ValueError("URI governance handoff requires REMOTE execution")
        context_uri = _durable_uri(specification, "context_uri")
        evidence_uri = _durable_uri(specification, "evidence_uri")
        return json.dumps(
            {
                EVIDENCE_KEY: {
                    "schema_version": HANDOFF_SCHEMA_VERSION,
                    "transport": "URI",
                    "attestation_required": {"algorithm": "Ed25519"},
                    "context": _context(plan, specification),
                    "context_uri": context_uri,
                    "evidence_uri": evidence_uri,
                }
            },
            separators=(",", ":"),
            sort_keys=True,
        ).encode("utf-8")


class GovernanceEvidenceCollector:
    def __init__(
        self,
        maximum_bytes: int = 512 * 1024,
        uri_publisher=None,
        signer=None,
    ) -> None:
        if maximum_bytes < 1:
            raise ValueError("maximum evidence size must be positive")
        self._maximum_bytes = maximum_bytes
        self._uri_publisher = uri_publisher
        self._signer = signer

    def collect(
        self,
        handoff: Optional[GovernanceHandoff],
        producer_attributes: bytes,
        committed_pending: bool = False,
        run_state: Optional[Mapping[str, object]] = None,
        bundle_can_clear: bool = False,
    ) -> bytes:
        """The outcome's extra attributes: the signed evidence bundle, the
        run's state when it reported one, and the producer's own attributes.

        ``committed_pending`` is a run whose data committed and whose
        evidence may not have been written yet (artio-run exit 3). A missing
        bundle is then not a broken handoff but evidence still to come:
        nothing is signed, the run state says evidence is pending, and the
        bundle arrives later through ``POST .../runs/{run_id}/evidence``.

        ``bundle_can_clear`` is a failed run of which nothing else says
        whether it committed: a bundle that says it did not settles it.
        """
        if handoff is None:
            if run_state is None:
                return producer_attributes
            return _with_run_state(run_state, producer_attributes)
        try:
            try:
                handoff.evidence_path.stat()
            except FileNotFoundError:
                if not committed_pending:
                    raise
                state = dict(run_state or {})
                # Whatever artio-run recorded, the bundle is not here: the
                # evidence is pending as far as Orchestra can see.
                state["evidence"] = "pending" if state.get("evidence") != "failed" else "failed"
                if "evidence" not in state.get("pending", []):
                    state["pending"] = [*state.get("pending", []), "evidence"]
                state["bundle_received"] = False
                return _payload({RUN_STATE_KEY: state}, producer_attributes)
            with handoff.evidence_path.open(encoding="utf-8") as stream:
                bundle = json.load(stream)
            _validate_bundle(bundle)
            evidence = self.attest(bundle, handoff.evidence_path, handoff.evidence_uri)
            payload = {EVIDENCE_KEY: evidence}
            if run_state is not None:
                state = {**_state_for_bundle(run_state, bundle), "bundle_received": True}
                delivery = bundle.get("delivery")
                delivery = delivery if isinstance(delivery, dict) else {}
                if delivery.get("rows_must_not_be_resent") is True:
                    state["rows_must_not_be_resent"] = True
                elif bundle_can_clear and delivery.get("data") == "not_committed":
                    state["rows_must_not_be_resent"] = False
                payload[RUN_STATE_KEY] = state
            return _payload(payload, producer_attributes)
        except FileNotFoundError as error:
            raise ValueError("governed execution did not produce its evidence bundle") from error
        except json.JSONDecodeError as error:
            raise ValueError("Artio Orchestra evidence bundle is not valid JSON") from error
        finally:
            handoff.cleanup()

    @staticmethod
    def without_evidence(run_state: Mapping[str, object], producer_attributes: bytes) -> bytes:
        """The extra attributes of a run whose evidence could not be taken:
        why, and nothing signed."""
        return _payload({RUN_STATE_KEY: dict(run_state)}, producer_attributes)

    def attest(
        self,
        bundle: Mapping[str, object],
        path: Optional[Path] = None,
        evidence_uri: Optional[str] = None,
    ) -> dict:
        """The signed evidence descriptor for a bundle: inline when it is
        small and no durable URI was asked for, published otherwise. What
        counts is its size as it is sent, not that of its file: a number can
        be longer, and white space is left out."""
        if self._signer is None:
            raise ValueError("governance evidence signer is not configured")
        evidence = {
            "schema_version": HANDOFF_SCHEMA_VERSION,
            "attestation": self._signer.sign(bundle),
        }
        if evidence_uri is None and len(attributes_json(bundle)) <= self._maximum_bytes:
            evidence["bundle"] = bundle
            return evidence
        if evidence_uri is None or self._uri_publisher is None or path is None:
            raise ValueError(
                "Artio Orchestra evidence bundle requires a configured durable URI publisher"
            )
        self._uri_publisher.publish_json(path, evidence_uri)
        evidence.update({"transport": "URI", "evidence_uri": evidence_uri})
        return evidence


def _with_run_state(run_state: Mapping[str, object], attributes: bytes) -> bytes:
    """The attributes with the run state beside a managed job's evidence
    descriptor, where the Master looks for both; any others are the
    producer's own and are kept as such."""
    try:
        document = json.loads(attributes) if attributes else None
    except (UnicodeDecodeError, json.JSONDecodeError):
        document = None
    if isinstance(document, dict) and EVIDENCE_KEY in document:
        document[RUN_STATE_KEY] = dict(run_state)
        return _payload(document, b"")
    return _payload({RUN_STATE_KEY: dict(run_state)}, attributes)


def _payload(document: dict, producer_attributes: bytes) -> bytes:
    if producer_attributes:
        document["producer_extra_attributes_base64"] = b64encode(producer_attributes).decode("ascii")
    return attributes_json(document)


def validate_bundle(bundle: object) -> None:
    """The checks a bundle passes before the Agent signs it."""
    _validate_bundle(bundle)


def _governance_specification(payload: bytes) -> Optional[Mapping[str, object]]:
    if not payload:
        return None
    try:
        document = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(document, dict) or GOVERNANCE_KEY not in document:
        return None
    specification = document[GOVERNANCE_KEY]
    if not isinstance(specification, dict):
        raise ValueError("artio_orchestra_governance must be a JSON object")
    return specification


def is_governed(payload: bytes) -> bool:
    """Whether a dispatch asks for governance, well formed or not."""
    try:
        return _governance_specification(payload) is not None
    except ValueError:
        return True


def is_repeatable(payload: bytes) -> bool:
    """Whether the dispatch's job declares that running it a second time does
    no harm (``artio_orchestra_governance.repeatable``). Not said: it does."""
    try:
        return (_governance_specification(payload) or {}).get("repeatable") is True
    except ValueError:
        return False


def _state_for_bundle(run_state: Mapping[str, object], bundle: Mapping[str, object]) -> dict:
    """The run state, if it is for the run this dispatch's bundle is for.

    The bundle carries the dispatch's own context; a run state naming another
    run is someone else's and is reported as unavailable, not attributed."""
    state = dict(run_state)
    native = state.get("native_run_id")
    if native is None or native == bundle.get("native_run_id"):
        return state
    return {
        "schema_version": state.get("schema_version"),
        "source": state.get("source"),
        "native_run_id": bundle.get("native_run_id"),
        "rows_must_not_be_resent": True,
        "state_unavailable": "the run state names run {!r}; this dispatch's evidence is for run {!r}".format(
            native, bundle.get("native_run_id")),
        "pending": [],
    }


def _context(plan: ExecutionPlan, specification: Mapping[str, object]) -> Mapping[str, str]:
    required = (
        "dataset_id",
        "identity_audit_handle",
        "component_version",
        "container_image_digest",
        "definition_version",
    )
    values = {}
    for name in required:
        value = specification.get(name)
        if not isinstance(value, str) or not value.strip():
            raise ValueError("artio_orchestra_governance requires {}".format(name))
        values[name] = value.strip()
    if re.fullmatch(r"sha256:[0-9a-f]{64}", values["container_image_digest"]) is None:
        raise ValueError(
            "artio_orchestra_governance container_image_digest must be sha256:<64 lowercase hex>"
        )
    if not isinstance(specification.get("repeatable", False), bool):
        raise ValueError("artio_orchestra_governance repeatable must be true or false")
    context = {
        "tenant_id": plan.tenant_id,
        "project_id": plan.project_id,
        "dataset_id": values["dataset_id"],
        "correlation_id": plan.message_id,
        "causation_id": _optional_text(specification, "causation_id") or plan.message_id,
        "environment_id": plan.target_environment_ref,
        "identity_audit_handle": values["identity_audit_handle"],
        "component_version": values["component_version"],
        "container_image_digest": values["container_image_digest"],
        "definition_version": values["definition_version"],
        "schedule_instance_id": plan.schedule_instance_id,
        "attempt_id": plan.attempt_id,
        "attempt_number": plan.attempt_number,
        "retention_class": _optional_text(specification, "retention_class") or "audit-7y",
        "classification": _optional_text(specification, "classification") or "INTERNAL",
    }
    trace_id = _optional_text(specification, "trace_id")
    if trace_id is not None:
        context["trace_id"] = trace_id
    if plan.parent_attempt_id is not None:
        context["parent_attempt_id"] = plan.parent_attempt_id
    return context


def _optional_text(document: Mapping[str, object], name: str) -> Optional[str]:
    value = document.get(name)
    if value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("artio_orchestra_governance {} must be a non-empty string".format(name))
    return value.strip()


def _require_argument_name(name: str, value: object) -> None:
    if not isinstance(value, str) or not value.startswith("--") or len(value) < 3:
        raise ValueError("artio_orchestra_governance {} must be a long option".format(name))


def _durable_uri(document: Mapping[str, object], name: str) -> str:
    value = _optional_text(document, name)
    if value is None:
        raise ValueError("artio_orchestra_governance requires {}".format(name))
    parsed = urlparse(value)
    if (
        not parsed.scheme
        or (not parsed.netloc and not parsed.path.startswith("/"))
        or parsed.username
        or parsed.password
        or parsed.query
        or parsed.fragment
    ):
        raise ValueError("artio_orchestra_governance {} must be a credential-free absolute URI".format(name))
    return value


def managed_handoff(payload: bytes):
    if not payload:
        return None
    try:
        document = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    if not isinstance(document, dict):
        return None
    descriptor = document.get(EVIDENCE_KEY)
    if (
        not isinstance(descriptor, dict)
        or descriptor.get("schema_version") != HANDOFF_SCHEMA_VERSION
        or descriptor.get("transport") != "URI"
    ):
        return None
    _durable_uri(descriptor, "context_uri")
    _durable_uri(descriptor, "evidence_uri")
    return descriptor


def _validate_bundle(bundle: object) -> None:
    if not isinstance(bundle, dict):
        raise ValueError("Artio Orchestra evidence bundle must be a JSON object")
    if bundle.get("schema_version") != BUNDLE_SCHEMA_VERSION:
        raise ValueError("unsupported Artio Orchestra evidence bundle schema_version")
    for name in ("project_id", "dataset_id", "native_run_id"):
        if not isinstance(bundle.get(name), str) or not bundle[name].strip():
            raise ValueError("Artio Orchestra evidence bundle requires {}".format(name))
    for name in ("artifacts", "dataset_versions", "evidence_events", "openlineage_events"):
        value = bundle.get(name, [])
        if not isinstance(value, list):
            raise ValueError("Artio Orchestra evidence bundle {} must be an array".format(name))
    for event in bundle.get("evidence_events", []):
        if not isinstance(event, dict) or re.fullmatch(
            r"sha256:[0-9a-f]{64}", event.get("container_image_digest", "")
        ) is None:
            raise ValueError(
                "Artio Orchestra evidence event container_image_digest must be sha256:<64 lowercase hex>"
            )