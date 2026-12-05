from dataclasses import dataclass
from datetime import datetime, timezone
from threading import RLock
from typing import List
from uuid import uuid4

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


@dataclass(frozen=True)
class AuditRecord:
    audit_id: str
    request_id: str
    occurred_at: datetime
    operator_id: str
    project_id: str
    method: str
    path: str
    status_code: int


class PostgresAuditStore:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "audit")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def record(
        self,
        request_id: str,
        operator_id: str,
        project_id: str,
        method: str,
        path: str,
        status_code: int,
    ) -> AuditRecord:
        record = AuditRecord(
            audit_id=str(uuid4()),
            request_id=request_id,
            occurred_at=datetime.now(timezone.utc),
            operator_id=operator_id or "anonymous",
            project_id=project_id,
            method=method,
            path=path,
            status_code=status_code,
        )
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO operator_audit_records (
                    audit_id, request_id, occurred_at, operator_id,
                    project_id, method, path, status_code
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """,
                (
                    record.audit_id,
                    record.request_id,
                    record.occurred_at.isoformat(),
                    record.operator_id,
                    record.project_id,
                    record.method,
                    record.path,
                    record.status_code,
                ),
            )
        return record

    def list_for_project(self, project_id: str, limit: int = 100) -> List[AuditRecord]:
        if limit < 1 or limit > 1000:
            raise ValueError("audit limit must be between 1 and 1000")
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT * FROM operator_audit_records
                WHERE project_id = %s ORDER BY occurred_at DESC, audit_id DESC LIMIT %s
                """,
                (project_id, limit),
            ).fetchall()
        return [
            AuditRecord(
                audit_id=row["audit_id"],
                request_id=row["request_id"],
                occurred_at=datetime.fromisoformat(row["occurred_at"]),
                operator_id=row["operator_id"],
                project_id=row["project_id"],
                method=row["method"],
                path=row["path"],
                status_code=row["status_code"],
            )
            for row in rows
        ]

    def purge_before(self, before: datetime, limit: int = 1000) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM operator_audit_records
                WHERE ctid IN (
                    SELECT ctid FROM operator_audit_records
                    WHERE occurred_at < %s
                    ORDER BY occurred_at ASC, audit_id ASC
                    LIMIT %s
                )
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            )
            return cursor.rowcount

    def close(self) -> None:
        with self._lock:
            self._connection.close()
