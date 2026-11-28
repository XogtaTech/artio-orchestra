import json
import hashlib
import sqlite3
from datetime import datetime
from pathlib import Path
from threading import RLock
from typing import Any, Dict, List, Optional, Union

from artio_orchestra_core import (
    ArtifactReference,
    DigestAlgorithm,
    EvidenceEvent,
    EvidenceStatus,
    OperationType,
)
from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns


class SQLiteEvidenceStore:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            for statement in EVIDENCE_SCHEMA:
                self._connection.execute(statement)
            columns = {
                row[1]
                for row in self._connection.execute(
                    "PRAGMA table_info(governance_evidence_events)"
                ).fetchall()
            }
            for name, definition in {
                "schedule_instance_id": "TEXT",
                "attempt_id": "TEXT",
                "attempt_number": "INTEGER",
                "parent_attempt_id": "TEXT",
            }.items():
                if name not in columns:
                    self._connection.execute(
                        "ALTER TABLE governance_evidence_events ADD COLUMN {} {}".format(
                            name, definition
                        )
                    )
        migrate_sqlite(
            self._connection,
            "governance-evidence",
            (SQLiteMigration(1, require_columns({
                "governance_artifacts": (
                    "project_id", "artifact_id", "digest_algorithm", "digest_value",
                    "producer_run_id",
                ),
                "governance_evidence_events": (
                    "project_id", "event_id", "correlation_id", "component_name",
                    "operation_type", "status", "occurred_at",
                ),
                "governance_openlineage_events": (
                    "project_id", "event_id", "event_time", "event_type",
                    "run_id", "job_namespace", "job_name", "payload_json",
                ),
            })),
            SQLiteMigration(2, require_columns({
                "governance_evidence_events": ("container_image_digest",),
            })),
            SQLiteMigration(3, require_columns({
                "governance_evidence_events": (
                    "schedule_instance_id", "attempt_id", "attempt_number",
                    "parent_attempt_id",
                ),
            })),
        ),
        )

    def register_artifact(self, artifact: ArtifactReference) -> ArtifactReference:
        with self._lock:
            try:
                with self._connection:
                    self._connection.execute(
                        """
                        INSERT INTO governance_artifacts (
                            project_id, artifact_id, tenant_id, kind, uri, media_type,
                            digest_algorithm, digest_value, size_bytes, schema_fingerprint,
                            producer_run_id, retention_class, classification, created_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            artifact.project_id,
                            artifact.artifact_id,
                            artifact.tenant_id,
                            artifact.kind,
                            artifact.uri,
                            artifact.media_type,
                            artifact.digest_algorithm.value,
                            artifact.digest_value,
                            artifact.size_bytes,
                            artifact.schema_fingerprint,
                            artifact.producer_run_id,
                            artifact.retention_class,
                            artifact.classification,
                            artifact.created_at.isoformat(),
                        ),
                    )
            except sqlite3.IntegrityError as error:
                try:
                    existing = self.get_artifact(artifact.project_id, artifact.artifact_id)
                except KeyError:
                    raise ValueError("artifact registration violates governance constraints") from error
                if existing == artifact:
                    return existing
                raise ValueError("artifact {} already exists".format(artifact.artifact_id)) from error
        return artifact

    def get_artifact(self, project_id: str, artifact_id: str) -> ArtifactReference:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM governance_artifacts
                WHERE project_id = ? AND artifact_id = ?
                """,
                (project_id, artifact_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown artifact: {}/{}".format(project_id, artifact_id))
        return self._artifact_from_row(row)

    def list_artifacts(
        self,
        project_id: str,
        producer_run_id: Optional[str] = None,
    ) -> List[ArtifactReference]:
        query = "SELECT * FROM governance_artifacts WHERE project_id = ?"
        parameters = [project_id]
        if producer_run_id is not None:
            query += " AND producer_run_id = ?"
            parameters.append(producer_run_id)
        query += " ORDER BY created_at DESC, artifact_id DESC"
        with self._lock:
            rows = self._connection.execute(query, tuple(parameters)).fetchall()
        return [self._artifact_from_row(row) for row in rows]

    def append_event(self, event: EvidenceEvent, dataset_registry=None) -> EvidenceEvent:
        artifact_ids = set(event.input_artifact_ids + event.output_artifact_ids)
        if event.native_manifest_artifact_id is not None:
            artifact_ids.add(event.native_manifest_artifact_id)
        for artifact_id in artifact_ids:
            artifact = self.get_artifact(event.project_id, artifact_id)
            if artifact.tenant_id != event.tenant_id:
                raise ValueError("evidence artifact tenant does not match event")
        if dataset_registry is not None:
            for dataset_version_id in set(
                event.consumed_dataset_version_ids + event.produced_dataset_version_ids
            ):
                dataset_version = dataset_registry.get_version(
                    event.project_id, dataset_version_id
                )
                if dataset_version.tenant_id != event.tenant_id:
                    raise ValueError("evidence dataset version tenant does not match event")
        with self._lock:
            try:
                with self._connection:
                    self._connection.execute(
                        """
                        INSERT INTO governance_evidence_events (
                            project_id, event_id, tenant_id, correlation_id, causation_id,
                            trace_id, component_name, component_version, native_run_id,
                            environment_id, schedule_instance_id, attempt_id,
                            attempt_number, parent_attempt_id,
                            identity_audit_handle, container_image_digest,
                            operation_type, status,
                            input_artifact_ids_json, output_artifact_ids_json,
                            consumed_dataset_version_ids_json,
                            produced_dataset_version_ids_json,
                            native_manifest_artifact_id, error_code, error_category,
                            retryable, occurred_at
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            event.project_id,
                            event.event_id,
                            event.tenant_id,
                            event.correlation_id,
                            event.causation_id,
                            event.trace_id,
                            event.component_name,
                            event.component_version,
                            event.native_run_id,
                            event.environment_id,
                            event.schedule_instance_id,
                            event.attempt_id,
                            event.attempt_number,
                            event.parent_attempt_id,
                            event.identity_audit_handle,
                            event.container_image_digest,
                            event.operation_type.value,
                            event.status.value,
                            json.dumps(list(event.input_artifact_ids), sort_keys=True),
                            json.dumps(list(event.output_artifact_ids), sort_keys=True),
                            json.dumps(list(event.consumed_dataset_version_ids), sort_keys=True),
                            json.dumps(list(event.produced_dataset_version_ids), sort_keys=True),
                            event.native_manifest_artifact_id,
                            event.error_code,
                            event.error_category,
                            None if event.retryable is None else int(event.retryable),
                            event.occurred_at.isoformat(),
                        ),
                    )
            except sqlite3.IntegrityError as error:
                try:
                    existing = self.get_event(event.project_id, event.event_id)
                except KeyError:
                    raise ValueError("evidence event violates governance constraints") from error
                if existing == event:
                    return existing
                raise ValueError("evidence event {} already exists".format(event.event_id)) from error
        return event

    def get_event(self, project_id: str, event_id: str) -> EvidenceEvent:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM governance_evidence_events
                WHERE project_id = ? AND event_id = ?
                """,
                (project_id, event_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown evidence event: {}/{}".format(project_id, event_id))
        return self._event_from_row(row)

    def list_events(
        self,
        project_id: str,
        correlation_id: Optional[str] = None,
        native_run_id: Optional[str] = None,
    ) -> List[EvidenceEvent]:
        query = "SELECT * FROM governance_evidence_events WHERE project_id = ?"
        parameters = [project_id]
        if correlation_id is not None:
            query += " AND correlation_id = ?"
            parameters.append(correlation_id)
        if native_run_id is not None:
            query += " AND native_run_id = ?"
            parameters.append(native_run_id)
        query += " ORDER BY occurred_at DESC, event_id DESC"
        with self._lock:
            rows = self._connection.execute(query, tuple(parameters)).fetchall()
        return [self._event_from_row(row) for row in rows]

    def append_openlineage_event(self, project_id: str, event: Dict[str, Any]) -> Dict[str, Any]:
        payload = json.dumps(event, sort_keys=True, separators=(",", ":"))
        event_id = hashlib.sha256(payload.encode("utf-8")).hexdigest()
        run = event["run"]
        job = event["job"]
        with self._lock:
            try:
                with self._connection:
                    self._connection.execute(
                        """
                        INSERT INTO governance_openlineage_events (
                            project_id, event_id, event_time, event_type, run_id,
                            job_namespace, job_name, payload_json
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
                        """,
                        (
                            project_id,
                            event_id,
                            event["eventTime"],
                            event["eventType"],
                            run["runId"],
                            job["namespace"],
                            job["name"],
                            payload,
                        ),
                    )
            except sqlite3.IntegrityError as error:
                try:
                    existing = self.get_openlineage_event(project_id, event_id)
                except KeyError:
                    raise ValueError("OpenLineage event violates governance constraints") from error
                if existing == event:
                    return existing
                raise ValueError("OpenLineage event {} already exists".format(event_id)) from error
        return event

    def get_openlineage_event(self, project_id: str, event_id: str) -> Dict[str, Any]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT payload_json FROM governance_openlineage_events
                WHERE project_id = ? AND event_id = ?
                """,
                (project_id, event_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown OpenLineage event: {}/{}".format(project_id, event_id))
        return json.loads(row["payload_json"])

    def list_openlineage_events(
        self,
        project_id: str,
        run_id: Optional[str] = None,
        job_namespace: Optional[str] = None,
        job_name: Optional[str] = None,
    ) -> List[Dict[str, Any]]:
        query = "SELECT payload_json FROM governance_openlineage_events WHERE project_id = ?"
        parameters = [project_id]
        for column, value in (
            ("run_id", run_id),
            ("job_namespace", job_namespace),
            ("job_name", job_name),
        ):
            if value is not None:
                query += " AND {} = ?".format(column)
                parameters.append(value)
        query += " ORDER BY event_time ASC, event_id ASC"
        with self._lock:
            rows = self._connection.execute(query, tuple(parameters)).fetchall()
        return [json.loads(row["payload_json"]) for row in rows]

    def snapshot(self, project_id: str) -> List[Dict[str, Any]]:
        records = []
        with self._lock:
            artifacts = self._connection.execute(
                """
                SELECT * FROM governance_artifacts
                WHERE project_id = ? ORDER BY artifact_id
                """,
                (project_id,),
            ).fetchall()
            events = self._connection.execute(
                """
                SELECT * FROM governance_evidence_events
                WHERE project_id = ? ORDER BY event_id
                """,
                (project_id,),
            ).fetchall()
            lineage = self._connection.execute(
                """
                SELECT event_id, payload_json FROM governance_openlineage_events
                WHERE project_id = ? ORDER BY event_id
                """,
                (project_id,),
            ).fetchall()
        for row in artifacts:
            records.append({"kind": "artifact", "record": dict(row)})
        for row in events:
            record = dict(row)
            for field_name in (
                "input_artifact_ids_json",
                "output_artifact_ids_json",
                "consumed_dataset_version_ids_json",
                "produced_dataset_version_ids_json",
            ):
                record[field_name[:-5]] = json.loads(record.pop(field_name))
            records.append({"kind": "evidence", "record": record})
        for row in lineage:
            records.append({
                "kind": "openlineage",
                "record": json.loads(row["payload_json"]),
            })
        return records

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    @staticmethod
    def _artifact_from_row(row) -> ArtifactReference:
        return ArtifactReference(
            artifact_id=row["artifact_id"],
            tenant_id=row["tenant_id"],
            project_id=row["project_id"],
            kind=row["kind"],
            uri=row["uri"],
            media_type=row["media_type"],
            digest_algorithm=DigestAlgorithm(row["digest_algorithm"]),
            digest_value=row["digest_value"],
            size_bytes=row["size_bytes"],
            schema_fingerprint=row["schema_fingerprint"],
            producer_run_id=row["producer_run_id"],
            retention_class=row["retention_class"],
            classification=row["classification"],
            created_at=datetime.fromisoformat(row["created_at"]),
        )

    @staticmethod
    def _event_from_row(row) -> EvidenceEvent:
        retryable = row["retryable"]
        return EvidenceEvent(
            event_id=row["event_id"],
            tenant_id=row["tenant_id"],
            project_id=row["project_id"],
            correlation_id=row["correlation_id"],
            causation_id=row["causation_id"],
            trace_id=row["trace_id"],
            component_name=row["component_name"],
            component_version=row["component_version"],
            container_image_digest=row["container_image_digest"],
            native_run_id=row["native_run_id"],
            environment_id=row["environment_id"],
            schedule_instance_id=row["schedule_instance_id"],
            attempt_id=row["attempt_id"],
            attempt_number=row["attempt_number"],
            parent_attempt_id=row["parent_attempt_id"],
            identity_audit_handle=row["identity_audit_handle"],
            operation_type=OperationType(row["operation_type"]),
            status=EvidenceStatus(row["status"]),
            input_artifact_ids=json.loads(row["input_artifact_ids_json"]),
            output_artifact_ids=json.loads(row["output_artifact_ids_json"]),
            consumed_dataset_version_ids=json.loads(row["consumed_dataset_version_ids_json"]),
            produced_dataset_version_ids=json.loads(row["produced_dataset_version_ids_json"]),
            native_manifest_artifact_id=row["native_manifest_artifact_id"],
            error_code=row["error_code"],
            error_category=row["error_category"],
            retryable=None if retryable is None else bool(retryable),
            occurred_at=datetime.fromisoformat(row["occurred_at"]),
        )


EVIDENCE_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS governance_artifacts (
        project_id TEXT NOT NULL,
        artifact_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        kind TEXT NOT NULL,
        uri TEXT NOT NULL,
        media_type TEXT NOT NULL,
        digest_algorithm TEXT NOT NULL CHECK (digest_algorithm IN ('SHA256', 'SHA384', 'SHA512')),
        digest_value TEXT NOT NULL,
        size_bytes INTEGER CHECK (size_bytes IS NULL OR size_bytes >= 0),
        schema_fingerprint TEXT,
        producer_run_id TEXT NOT NULL,
        retention_class TEXT NOT NULL,
        classification TEXT NOT NULL,
        created_at TEXT NOT NULL,
        PRIMARY KEY (project_id, artifact_id),
        UNIQUE (project_id, uri, digest_algorithm, digest_value)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS governance_evidence_events (
        project_id TEXT NOT NULL,
        event_id TEXT NOT NULL,
        tenant_id TEXT NOT NULL,
        correlation_id TEXT NOT NULL,
        causation_id TEXT,
        trace_id TEXT,
        component_name TEXT NOT NULL,
        component_version TEXT NOT NULL,
        native_run_id TEXT NOT NULL,
        environment_id TEXT NOT NULL,
        schedule_instance_id TEXT,
        attempt_id TEXT,
        attempt_number INTEGER CHECK (attempt_number IS NULL OR attempt_number >= 0),
        parent_attempt_id TEXT,
        identity_audit_handle TEXT NOT NULL,
        container_image_digest TEXT NOT NULL,
        operation_type TEXT NOT NULL,
        status TEXT NOT NULL,
        input_artifact_ids_json TEXT NOT NULL,
        output_artifact_ids_json TEXT NOT NULL,
        consumed_dataset_version_ids_json TEXT NOT NULL,
        produced_dataset_version_ids_json TEXT NOT NULL,
        native_manifest_artifact_id TEXT,
        error_code TEXT,
        error_category TEXT,
        retryable INTEGER CHECK (retryable IS NULL OR retryable IN (0, 1)),
        occurred_at TEXT NOT NULL,
        PRIMARY KEY (project_id, event_id)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS governance_openlineage_events (
        project_id TEXT NOT NULL,
        event_id TEXT NOT NULL,
        event_time TEXT NOT NULL,
        event_type TEXT NOT NULL CHECK (event_type IN ('START', 'RUNNING', 'COMPLETE', 'ABORT', 'FAIL', 'OTHER')),
        run_id TEXT NOT NULL,
        job_namespace TEXT NOT NULL,
        job_name TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        PRIMARY KEY (project_id, event_id)
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_governance_artifacts_run ON governance_artifacts (project_id, producer_run_id, created_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_governance_evidence_correlation ON governance_evidence_events (project_id, correlation_id, occurred_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_governance_evidence_run ON governance_evidence_events (project_id, native_run_id, occurred_at DESC)",
    "CREATE INDEX IF NOT EXISTS idx_governance_evidence_attempt ON governance_evidence_events (project_id, schedule_instance_id, attempt_number)",
    "CREATE INDEX IF NOT EXISTS idx_governance_openlineage_run ON governance_openlineage_events (project_id, run_id, event_time)",
    "CREATE INDEX IF NOT EXISTS idx_governance_openlineage_job ON governance_openlineage_events (project_id, job_namespace, job_name, event_time DESC)",
)