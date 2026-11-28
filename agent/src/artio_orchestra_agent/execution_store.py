import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Optional, Union

from artio_orchestra_core import RuntimeType, attempt_id as derive_attempt_id


@dataclass(frozen=True)
class ExecutionRecord:
    message_id: str
    run_id: str
    runtime_type: RuntimeType
    started_at: datetime
    status: str
    schedule_instance_id: str
    attempt_id: str
    attempt_number: int
    parent_attempt_id: Optional[str] = None
    remote_handle: Optional[str] = None
    completed_at: Optional[datetime] = None
    selected_pool: Optional[str] = None
    resume_pool: Optional[str] = None
    checkpoint_ref: Optional[str] = None
    preemption_count: int = 0
    preemption_reason: Optional[str] = None


class SQLiteExecutionStore:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.execute("PRAGMA busy_timeout = 5000")
        self._connection.execute("PRAGMA journal_mode = WAL")
        self._connection.execute("PRAGMA synchronous = NORMAL")
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS artio_orchestra_agent_schema_versions (
                    component TEXT PRIMARY KEY,
                    version INTEGER NOT NULL CHECK (version >= 0),
                    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                )
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS agent_executions (
                    message_id TEXT PRIMARY KEY,
                    run_id TEXT NOT NULL,
                    runtime_type TEXT NOT NULL,
                    started_at TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'COMPLETED')),
                    remote_handle TEXT,
                    completed_at TEXT,
                    selected_pool TEXT,
                    resume_pool TEXT,
                    checkpoint_ref TEXT,
                    preemption_count INTEGER NOT NULL DEFAULT 0 CHECK (preemption_count >= 0),
                    preemption_reason TEXT,
                    schedule_instance_id TEXT,
                    attempt_id TEXT,
                    attempt_number INTEGER NOT NULL DEFAULT 0,
                    parent_attempt_id TEXT
                )
                """
            )
            columns = {
                row[1]
                for row in self._connection.execute(
                    "PRAGMA table_info(agent_executions)"
                ).fetchall()
            }
            additions = {
                "selected_pool": "TEXT",
                "resume_pool": "TEXT",
                "checkpoint_ref": "TEXT",
                "preemption_count": "INTEGER NOT NULL DEFAULT 0",
                "preemption_reason": "TEXT",
                "schedule_instance_id": "TEXT",
                "attempt_id": "TEXT",
                "attempt_number": "INTEGER NOT NULL DEFAULT 0",
                "parent_attempt_id": "TEXT",
            }
            for name, definition in additions.items():
                if name not in columns:
                    self._connection.execute(
                        "ALTER TABLE agent_executions ADD COLUMN {} {}".format(
                            name, definition
                        )
                    )
                    columns.add(name)
            required = {
                "message_id", "run_id", "runtime_type", "started_at",
                "status", "remote_handle", "completed_at", "selected_pool",
                "resume_pool", "checkpoint_ref", "preemption_count",
                "preemption_reason",
                "schedule_instance_id", "attempt_id", "attempt_number",
                "parent_attempt_id",
            }
            if not required <= columns:
                raise RuntimeError("agent execution schema mismatch")
            self._connection.execute(
                """
                INSERT INTO artio_orchestra_agent_schema_versions (component, version)
                VALUES ('executions', 3)
                ON CONFLICT(component) DO UPDATE SET
                    version = excluded.version,
                    updated_at = CURRENT_TIMESTAMP
                """
            )
            self._connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_agent_executions_completed_at
                ON agent_executions (completed_at)
                WHERE status = 'COMPLETED'
                """
            )

    def start(
        self,
        message_id: str,
        run_id: str,
        runtime_type: RuntimeType,
        started_at: datetime,
        selected_pool: Optional[str] = None,
        schedule_instance_id: Optional[str] = None,
        attempt_id: Optional[str] = None,
        attempt_number: int = 0,
        parent_attempt_id: Optional[str] = None,
    ) -> ExecutionRecord:
        if started_at.tzinfo is None:
            raise ValueError("execution start timestamp must be timezone-aware")
        if not message_id or not run_id:
            raise ValueError("message and run IDs are required")
        instance_id = schedule_instance_id or run_id
        resolved_attempt_id = attempt_id or derive_attempt_id(instance_id, attempt_number)
        if attempt_number < 0:
            raise ValueError("attempt_number cannot be negative")
        if attempt_number > 0 and not parent_attempt_id:
            raise ValueError("retry attempt requires parent_attempt_id")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT OR IGNORE INTO agent_executions (
                    message_id, run_id, runtime_type, started_at, status,
                    selected_pool, schedule_instance_id, attempt_id,
                    attempt_number, parent_attempt_id
                ) VALUES (?, ?, ?, ?, 'ACTIVE', ?, ?, ?, ?, ?)
                """,
                (
                    message_id,
                    run_id,
                    runtime_type.value,
                    started_at.astimezone(timezone.utc).isoformat(),
                    selected_pool,
                    instance_id,
                    resolved_attempt_id,
                    attempt_number,
                    parent_attempt_id,
                ),
            )
            if cursor.rowcount != 1:
                existing = self.get(message_id)
                if existing.runtime_type is not runtime_type:
                    raise ValueError("message ID is already assigned to another runtime")
                return existing
        return self.get(message_id)

    def get(self, message_id: str) -> ExecutionRecord:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT message_id, run_id, runtime_type, started_at, status,
                      remote_handle, completed_at, selected_pool, resume_pool,
                      checkpoint_ref, preemption_count, preemption_reason
                      , schedule_instance_id, attempt_id, attempt_number,
                      parent_attempt_id
                FROM agent_executions WHERE message_id = ?
                """,
                (message_id,),
            ).fetchone()
        if row is None:
            raise KeyError("unknown execution")
        return self._record(row)

    def find(self, message_id: str) -> Optional[ExecutionRecord]:
        try:
            return self.get(message_id)
        except KeyError:
            return None

    def attach_remote_handle(
        self,
        message_id: str,
        runtime_type: RuntimeType,
        handle: str,
    ) -> ExecutionRecord:
        if not handle:
            raise ValueError("remote handle is required")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE agent_executions SET remote_handle = ?
                WHERE message_id = ? AND runtime_type = ? AND status = 'ACTIVE'
                  AND (remote_handle IS NULL OR remote_handle = ?)
                """,
                (handle, message_id, runtime_type.value, handle),
            )
            if cursor.rowcount != 1:
                existing = self.get(message_id)
                if existing.remote_handle != handle:
                    raise ValueError("execution already has a different remote handle")
        return self.get(message_id)

    def complete(self, message_id: str, completed_at: datetime) -> ExecutionRecord:
        if completed_at.tzinfo is None:
            raise ValueError("completion timestamp must be timezone-aware")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE agent_executions SET status = 'COMPLETED', completed_at = ?
                WHERE message_id = ? AND status = 'ACTIVE'
                """,
                (completed_at.astimezone(timezone.utc).isoformat(), message_id),
            )
            if cursor.rowcount != 1:
                existing = self.get(message_id)
                if existing.status != "COMPLETED":
                    raise ValueError("execution is not active")
                return existing
        return self.get(message_id)

    def record_preemption(
        self,
        message_id: str,
        reason: str,
        resume_pool: str,
        checkpoint_ref: Optional[str] = None,
    ) -> ExecutionRecord:
        if not reason.strip() or not resume_pool.strip():
            raise ValueError("preemption reason and resume pool are required")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE agent_executions
                SET resume_pool = ?, checkpoint_ref = ?,
                    preemption_count = preemption_count + 1,
                    preemption_reason = ?
                WHERE message_id = ? AND status = 'ACTIVE'
                """,
                (resume_pool, checkpoint_ref, reason, message_id),
            )
            if cursor.rowcount != 1:
                raise ValueError("execution is not active")
        return self.get(message_id)

    def mark_resumed(self, message_id: str, selected_pool: str) -> ExecutionRecord:
        if not selected_pool.strip():
            raise ValueError("selected pool is required")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE agent_executions
                SET selected_pool = ?, resume_pool = NULL
                WHERE message_id = ? AND status = 'ACTIVE'
                """,
                (selected_pool, message_id),
            )
            if cursor.rowcount != 1:
                raise ValueError("execution is not active")
        return self.get(message_id)

    def purge_completed(self, before: datetime, limit: int = 1000) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM agent_executions
                WHERE rowid IN (
                    SELECT rowid FROM agent_executions
                    WHERE status = 'COMPLETED' AND completed_at < ?
                    ORDER BY completed_at ASC
                    LIMIT ?
                )
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            )
            return cursor.rowcount

    def close(self) -> None:
        self._connection.close()

    @staticmethod
    def _record(row) -> ExecutionRecord:
        return ExecutionRecord(
            message_id=row[0],
            run_id=row[1],
            runtime_type=RuntimeType(row[2]),
            started_at=datetime.fromisoformat(row[3]),
            status=row[4],
            remote_handle=row[5],
            completed_at=datetime.fromisoformat(row[6]) if row[6] else None,
            selected_pool=row[7],
            resume_pool=row[8],
            checkpoint_ref=row[9],
            preemption_count=row[10],
            preemption_reason=row[11],
            schedule_instance_id=row[12] or row[1],
            attempt_id=row[13] or derive_attempt_id(row[12] or row[1], row[14] or 0),
            attempt_number=row[14] or 0,
            parent_attempt_id=row[15],
        )