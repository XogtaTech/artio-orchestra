import json
import hashlib
from dataclasses import fields
from datetime import datetime
from threading import RLock
from typing import Any, Dict, List, Optional, Tuple

import psycopg

from artio_orchestra_core import (
    ArtifactReference,
    DigestAlgorithm,
    EvidenceEvent,
    EvidenceStatus,
    OperationType,
    SignedBundle,
)
from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


ArchiveKey = Tuple[int, int]

# (record kind, table, the record as JSON text without its archive key)
_ARCHIVE_SOURCES = (
    (
        "artifact",
        "governance_artifacts",
        "(to_jsonb(source) - 'archive_xid' - 'archive_seq')::text",
    ),
    (
        "evidence",
        "governance_evidence_events",
        "(to_jsonb(source) - 'archive_xid' - 'archive_seq')::text",
    ),
    ("openlineage", "governance_openlineage_events", "source.payload_json"),
    (
        "signed_bundle",
        "governance_signed_bundles",
        "(to_jsonb(source) - 'archive_xid' - 'archive_seq')::text",
    ),
)
_SIGNED_BUNDLE_FIELDS = tuple(field.name for field in fields(SignedBundle))
_EVIDENCE_LIST_FIELDS = (
    "input_artifact_ids_json",
    "output_artifact_ids_json",
    "consumed_dataset_version_ids_json",
    "produced_dataset_version_ids_json",
)


def _archive_record(kind: str, body: str) -> Dict[str, Any]:
    record = json.loads(body)
    if kind == "evidence":
        for field_name in _EVIDENCE_LIST_FIELDS:
            record[field_name[:-5]] = json.loads(record.pop(field_name))
    return record


class PostgresEvidenceStore:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "governance-evidence")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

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
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
            except psycopg.IntegrityError as error:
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
                WHERE project_id = %s AND artifact_id = %s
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
        query = "SELECT * FROM governance_artifacts WHERE project_id = %s"
        parameters = [project_id]
        if producer_run_id is not None:
            query += " AND producer_run_id = %s"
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
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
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
            except psycopg.IntegrityError as error:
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
                WHERE project_id = %s AND event_id = %s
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
        query = "SELECT * FROM governance_evidence_events WHERE project_id = %s"
        parameters = [project_id]
        if correlation_id is not None:
            query += " AND correlation_id = %s"
            parameters.append(correlation_id)
        if native_run_id is not None:
            query += " AND native_run_id = %s"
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
                        ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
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
            except psycopg.IntegrityError as error:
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
                WHERE project_id = %s AND event_id = %s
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
        query = "SELECT payload_json FROM governance_openlineage_events WHERE project_id = %s"
        parameters = [project_id]
        for column, value in (
            ("run_id", run_id),
            ("job_namespace", job_namespace),
            ("job_name", job_name),
        ):
            if value is not None:
                query += " AND {} = %s".format(column)
                parameters.append(value)
        query += " ORDER BY event_time ASC, event_id ASC"
        with self._lock:
            rows = self._connection.execute(query, tuple(parameters)).fetchall()
        return [json.loads(row["payload_json"]) for row in rows]

    def record_signed_bundle(self, record: SignedBundle) -> None:
        """Keep an accepted bundle's signature; a repeat of the same one changes nothing."""
        with self._lock, self._connection:
            # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- FP: column names come from the SignedBundle dataclass, values are bound parameters
            self._connection.execute(
                "INSERT INTO governance_signed_bundles ({}) VALUES ({}) ON CONFLICT DO NOTHING".format(  # nosec B608 -- FP: column names come from the SignedBundle dataclass, values are bound parameters
                    ", ".join(_SIGNED_BUNDLE_FIELDS), ", ".join(["%s"] * len(_SIGNED_BUNDLE_FIELDS))
                ),
                tuple(getattr(record, name) for name in _SIGNED_BUNDLE_FIELDS),
            )

    def signed_bundles(self, project_id: str, run_id: str) -> List[SignedBundle]:
        """The signed bundles accepted for a run, oldest first.

        ``run_id`` is Orchestra's run id or the producer's own
        (``native_run_id``). Empty when the run has none, which for a run with
        evidence means its signature was not recorded.
        """
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT * FROM governance_signed_bundles
                WHERE project_id = %(project)s AND (run_id = %(run)s OR native_run_id = %(run)s)
                ORDER BY archive_xid, archive_seq
                """,
                {"project": project_id, "run": run_id},
            ).fetchall()
        return [SignedBundle.from_record(row) for row in rows]

    def has_evidence(self, project_id: str, run_id: str) -> bool:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT EXISTS (
                    SELECT 1 FROM governance_evidence_events
                    WHERE project_id = %(project)s
                      AND (schedule_instance_id = %(run)s OR native_run_id = %(run)s)
                ) AS present
                """,
                {"project": project_id, "run": run_id},
            ).fetchone()
        return bool(row["present"])

    # Write-once archive export (evidence_archive.EvidenceSegmentExporter).
    #
    # Every governance row carries an archive key, (archive_xid, archive_seq):
    # the id of the transaction that inserted it and a number from one
    # sequence shared by the governance tables. Pages are read in that order. A
    # row whose transaction is still open may hold a lower sequence number
    # than rows already committed, so a page never reads at or beyond the
    # horizon, the oldest transaction still running: everything below it has
    # finished, and no row can appear below it later. A cursor once passed
    # is therefore never revisited, and pages read in key order are gapless.

    def archive_horizon(self) -> int:
        """The oldest transaction id still running; rows below it are settled."""
        with self._lock:
            row = self._connection.execute(
                "SELECT pg_snapshot_xmin(pg_current_snapshot())::text AS horizon"
            ).fetchone()
        return int(row["horizon"])

    def archive_projects(self) -> List[str]:
        """Every project holding governance records, one index probe per project."""
        projects = set()
        with self._lock:
            for _, table, _ in _ARCHIVE_SOURCES:
                # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- FP: table names and SQL bodies come from the constant _ARCHIVE_SOURCES, fragments are constants, values are bound parameters
                rows = self._connection.execute(
                    """
                    WITH RECURSIVE projects(project_id) AS (
                        (SELECT project_id FROM {table} ORDER BY project_id LIMIT 1)
                        UNION ALL
                        SELECT (
                            SELECT project_id FROM {table}
                            WHERE project_id > projects.project_id
                            ORDER BY project_id LIMIT 1
                        ) FROM projects WHERE projects.project_id IS NOT NULL
                    )
                    SELECT project_id FROM projects WHERE project_id IS NOT NULL
                    """.format(table=table)  # nosec B608 -- FP: table names and SQL bodies come from the constant _ARCHIVE_SOURCES, fragments are constants, values are bound parameters
                ).fetchall()
                projects.update(row["project_id"] for row in rows)
        return sorted(projects)

    def archive_has_records(
        self, project_id: str, after: ArchiveKey, horizon: int
    ) -> bool:
        """Whether any settled record follows the cursor: one index probe per table."""
        probes = " OR ".join(
            """EXISTS (
                SELECT 1 FROM {table}
                WHERE project_id = %(project)s
                  AND (archive_xid, archive_seq) > (%(after_xid)s::xid8, %(after_seq)s)
                  AND archive_xid < %(horizon)s::xid8
            )""".format(table=table)  # nosec B608 -- FP: table names and SQL bodies come from the constant _ARCHIVE_SOURCES, fragments are constants, values are bound parameters
            for _, table, _ in _ARCHIVE_SOURCES
        )
        with self._lock:
            # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- FP: table names and SQL bodies come from the constant _ARCHIVE_SOURCES, fragments are constants, values are bound parameters
            row = self._connection.execute(
                "SELECT ({}) AS present".format(probes),
                {
                    "project": project_id,
                    "after_xid": str(after[0]),
                    "after_seq": after[1],
                    "horizon": str(horizon),
                },
            ).fetchone()
        return bool(row["present"])

    def archive_backlog(self, project_id: str, after: ArchiveKey) -> int:
        """Records after the cursor, settled or not: what the archive still owes."""
        counts = " + ".join(
            """(
                SELECT count(*) FROM {table}
                WHERE project_id = %(project)s
                  AND (archive_xid, archive_seq) > (%(after_xid)s::xid8, %(after_seq)s)
            )""".format(table=table)  # nosec B608 -- FP: table names and SQL bodies come from the constant _ARCHIVE_SOURCES, fragments are constants, values are bound parameters
            for _, table, _ in _ARCHIVE_SOURCES
        )
        with self._lock:
            # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- FP: table names and SQL bodies come from the constant _ARCHIVE_SOURCES, fragments are constants, values are bound parameters
            row = self._connection.execute(
                "SELECT ({}) AS backlog".format(counts),
                {"project": project_id, "after_xid": str(after[0]), "after_seq": after[1]},
            ).fetchone()
        return int(row["backlog"])

    def archive_page(
        self,
        project_id: str,
        after: ArchiveKey,
        limit: int,
        horizon: Optional[int] = None,
        through: Optional[ArchiveKey] = None,
        maximum_bytes: Optional[int] = None,
    ) -> List[Tuple[ArchiveKey, Dict[str, Any]]]:
        """At most ``limit`` records after ``after`` in archive-key order.

        Exactly one bound applies: ``horizon`` (rows of finished transactions
        only, for a new segment) or ``through`` (an inclusive last key, to
        re-read a segment already planned or written). ``maximum_bytes`` ends
        the page early, after at least one record, once its records reach that
        size: a signed bundle can be far larger than the other records.
        """
        if limit < 1:
            raise ValueError("archive page size must be positive")
        if (horizon is None) == (through is None):
            raise ValueError("archive page needs exactly one of horizon or through")
        if horizon is not None:
            bound = "archive_xid < %(horizon)s::xid8"
        else:
            bound = "(archive_xid, archive_seq) <= (%(through_xid)s::xid8, %(through_seq)s)"
        branches = " UNION ALL ".join(
            """(
                SELECT '{kind}' AS kind, archive_xid, archive_seq, {body} AS body
                FROM {table} AS source
                WHERE project_id = %(project)s
                  AND (archive_xid, archive_seq) > (%(after_xid)s::xid8, %(after_seq)s)
                  AND {bound}
                ORDER BY archive_xid, archive_seq
                LIMIT %(limit)s
            )""".format(kind=kind, table=table, body=body, bound=bound)  # nosec B608 -- FP: table names and SQL bodies come from the constant _ARCHIVE_SOURCES, fragments are constants, values are bound parameters
            for kind, table, body in _ARCHIVE_SOURCES
        )
        parameters = {
            "project": project_id,
            "after_xid": str(after[0]),
            "after_seq": after[1],
            "limit": limit,
            "horizon": None if horizon is None else str(horizon),
            "through_xid": None if through is None else str(through[0]),
            "through_seq": None if through is None else through[1],
            "maximum_bytes": maximum_bytes,
        }
        with self._lock:
            # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- FP: table names and SQL bodies come from the constant _ARCHIVE_SOURCES, fragments are constants, values are bound parameters
            rows = self._connection.execute(
                """
                SELECT kind, archive_xid::text AS archive_xid, archive_seq, body
                FROM (
                    SELECT *, sum(octet_length(body)) OVER (
                        ORDER BY archive_xid, archive_seq
                        ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
                    ) AS preceding_bytes
                    FROM ({}) AS branches
                ) AS page
                WHERE %(maximum_bytes)s::bigint IS NULL
                   OR coalesce(preceding_bytes, 0) < %(maximum_bytes)s::bigint
                ORDER BY page.archive_xid, page.archive_seq
                LIMIT %(limit)s
                """.format(branches),  # nosec B608 -- FP: table names and SQL bodies come from the constant _ARCHIVE_SOURCES, fragments are constants, values are bound parameters
                parameters,
            ).fetchall()
        return [
            (
                (int(row["archive_xid"]), int(row["archive_seq"])),
                {"kind": row["kind"], "record": _archive_record(row["kind"], row["body"])},
            )
            for row in rows
        ]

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
