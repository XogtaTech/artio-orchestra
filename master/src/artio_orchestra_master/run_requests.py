import sqlite3
import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import List, Optional, Union, Mapping

from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns


def _add_cancelled_status(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE run_requests_v2 (
            request_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            requested_by TEXT NOT NULL,
            requested_at TEXT NOT NULL,
            status TEXT NOT NULL CHECK (
                status IN ('PENDING', 'CLAIMED', 'DISPATCHED', 'REJECTED', 'CANCELLED')
            ),
            message_id TEXT,
            correlation_id TEXT,
            dispatched_at TEXT,
            parameters TEXT
        )
        """
    )
    connection.execute(
        """
        INSERT INTO run_requests_v2 (request_id, project_id, job_id, requested_by, requested_at,
                                     status, message_id, correlation_id, dispatched_at)
        SELECT request_id, project_id, job_id, requested_by, requested_at,
               status, message_id, correlation_id, dispatched_at
        FROM run_requests
        """
    )
    connection.execute("DROP TABLE run_requests")
    connection.execute("ALTER TABLE run_requests_v2 RENAME TO run_requests")


@dataclass(frozen=True)
class RunRequest:
    request_id: str
    project_id: str
    job_id: str
    requested_by: str
    requested_at: datetime
    # Run parameters the operator supplied with the request; the job sees
    # them as ARTIO_ORCHESTRA_PARAM_<NAME> in its environment. What makes a job's mode
    # — a full reload, a specific day — the operator's choice at run time
    # rather than a second job definition.
    parameters: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class RunRequestStatus:
    request_id: str
    project_id: str
    job_id: str
    requested_by: str
    requested_at: datetime
    status: str
    message_id: Optional[str]
    correlation_id: Optional[str]
    dispatched_at: Optional[datetime]


class SQLiteRunRequestStore:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS run_requests (
                    request_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    requested_by TEXT NOT NULL,
                    requested_at TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('PENDING', 'CLAIMED', 'DISPATCHED', 'REJECTED', 'CANCELLED')),
                    message_id TEXT,
                    correlation_id TEXT,
                    dispatched_at TEXT
                    , parameters TEXT
                )
                """
            )
        migrate_sqlite(
            self._connection,
            "run-requests",
            (
                SQLiteMigration(1, require_columns({
                    "run_requests": (
                        "request_id", "project_id", "job_id", "requested_by",
                        "requested_at", "status", "message_id", "correlation_id",
                    ),
                })),
                SQLiteMigration(2, _add_cancelled_status),
            ),
        )

    def _ensure_parameters_column(self) -> None:
        """A SQLite file created before run parameters existed gains the
        column here. PostgreSQL gets it from its migration; PRAGMA is not
        its language, and a failed statement there poisons the transaction."""
        if not type(self._connection).__module__.startswith("sqlite3"):
            return
        columns = {row[1] for row in self._connection.execute("PRAGMA table_info(run_requests)")}
        if "parameters" not in columns:
            with self._lock, self._connection:
                self._connection.execute("ALTER TABLE run_requests ADD COLUMN parameters TEXT")

    def enqueue(self, request: RunRequest) -> RunRequest:
        self._ensure_parameters_column()
        if request.requested_at.tzinfo is None:
            raise ValueError("run request timestamp must be timezone-aware")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT OR IGNORE INTO run_requests (
                    request_id, project_id, job_id, requested_by, requested_at, status, parameters
                ) VALUES (?, ?, ?, ?, ?, 'PENDING', ?)
                """,
                (
                    request.request_id,
                    request.project_id,
                    request.job_id,
                    request.requested_by,
                    request.requested_at.astimezone(timezone.utc).isoformat(),
                    json.dumps(dict(request.parameters)) if request.parameters else None,
                ),
            )
            if cursor.rowcount != 1:
                existing = self.get(request.request_id)
                if (
                    existing.project_id != request.project_id
                    or existing.job_id != request.job_id
                    or existing.requested_by != request.requested_by
                ):
                    raise ValueError("run request ID already exists")
                return existing
        return request

    def get(self, request_id: str) -> RunRequest:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT request_id, project_id, job_id, requested_by, requested_at, parameters
                FROM run_requests WHERE request_id = ?
                """,
                (request_id,),
            ).fetchone()
        if row is None:
            raise KeyError("unknown run request")
        return _request_from_row(row)

    def pending(self, limit: int = 100) -> List[RunRequest]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT request_id, project_id, job_id, requested_by, requested_at, parameters
                FROM run_requests WHERE status IN ('PENDING', 'CLAIMED')
                ORDER BY requested_at, request_id LIMIT ?
                """,
                (limit,),
            ).fetchall()
        return [_request_from_row(row) for row in rows]

    def list_for_project(self, project_id: str, limit: int = 100) -> List[RunRequestStatus]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT request_id, project_id, job_id, requested_by, requested_at,
                       status, message_id, correlation_id, dispatched_at
                FROM run_requests WHERE project_id = ?
                ORDER BY requested_at DESC, request_id DESC LIMIT ?
                """,
                (project_id, limit),
            ).fetchall()
        return [
            RunRequestStatus(
                row[0], row[1], row[2], row[3], datetime.fromisoformat(row[4]),
                row[5], row[6], row[7], datetime.fromisoformat(row[8]) if row[8] else None,
            )
            for row in rows
        ]

    def claim(self, request_id: str) -> bool:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                "UPDATE run_requests SET status = 'CLAIMED' WHERE request_id = ? AND status IN ('PENDING', 'CLAIMED')",
                (request_id,),
            )
        return cursor.rowcount == 1

    def complete(self, request_id: str, message_id: str, correlation_id: str) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE run_requests
                SET status = 'DISPATCHED', message_id = ?, correlation_id = ?, dispatched_at = ?
                WHERE request_id = ? AND status = 'CLAIMED'
                """,
                (message_id, correlation_id, datetime.now(timezone.utc).isoformat(), request_id),
            )
            if cursor.rowcount != 1:
                raise ValueError("run request claim is not active")

    def release(self, request_id: str) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                "UPDATE run_requests SET status = 'PENDING' WHERE request_id = ? AND status = 'CLAIMED'",
                (request_id,),
            )

    def reject(self, request_id: str) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                "UPDATE run_requests SET status = 'REJECTED' WHERE request_id = ? AND status = 'CLAIMED'",
                (request_id,),
            )
            if cursor.rowcount != 1:
                raise ValueError("run request claim is not active")

    def cancel(self, project_id: str, request_id: str) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE run_requests SET status = 'CANCELLED'
                WHERE project_id = ? AND request_id = ? AND status = 'PENDING'
                """,
                (project_id, request_id),
            )
            if cursor.rowcount == 1:
                return
            row = self._connection.execute(
                "SELECT status FROM run_requests WHERE project_id = ? AND request_id = ?",
                (project_id, request_id),
            ).fetchone()
            if row is None:
                raise KeyError("unknown run request")
            raise ValueError("run request cannot be cancelled from {}".format(row[0]))

    def close(self) -> None:
        self._connection.close()

def _request_from_row(row) -> RunRequest:
    parameters = json.loads(row[5]) if len(row) > 5 and row[5] else {}
    return RunRequest(row[0], row[1], row[2], row[3], datetime.fromisoformat(row[4]), parameters)
