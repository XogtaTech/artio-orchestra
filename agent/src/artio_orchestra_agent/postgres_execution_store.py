"""PostgreSQL execution journal for multi-replica agents.

It lives in a shared database so every replica of an agent (same
``agent_id``, competing consumers of the same topics) observes and advances the same run identity, remote handles, and
deduplication state across pod restarts and failovers.
"""

from datetime import datetime, timezone
from typing import List, Optional, Sequence, Tuple

import psycopg

from artio_orchestra_core import RuntimeType, attempt_id as derive_attempt_id
from artio_orchestra_agent.execution_store import HELD, ExecutionRecord
from artio_orchestra_agent.watch_arrivals import WatchArrivals
from artio_orchestra_kafka.outage import connect as network_connect
from artio_orchestra_kafka.postgres_schema import (
    AGENT_EXECUTIONS_SCHEMA,
    ensure_journal_index,
    ensure_journal_outcomes,
    ensure_relations,
    journal_keeps_outcomes,
)


# Each in two forms: _BEFORE is for a journal that has not got the columns of
# v1.7.0 yet (``journal_keeps_outcomes``).
_GET = """
SELECT message_id, run_id, runtime_type, started_at, status,
       remote_handle, completed_at, selected_pool, resume_pool,
       checkpoint_ref, preemption_count, preemption_reason,
       schedule_instance_id, attempt_id, attempt_number,
       parent_attempt_id, owner,
       COALESCE(lease_expires_at <= now(), TRUE),
       final_outcome, local_job, cancellation
FROM agent_executions WHERE message_id = %s
"""
_GET_BEFORE = """
SELECT message_id, run_id, runtime_type, started_at, status,
       remote_handle, completed_at, selected_pool, resume_pool,
       checkpoint_ref, preemption_count, preemption_reason,
       schedule_instance_id, attempt_id, attempt_number,
       parent_attempt_id, owner,
       COALESCE(lease_expires_at <= now(), TRUE),
       NULL, NULL, NULL
FROM agent_executions WHERE message_id = %s
"""
_START = """
INSERT INTO agent_executions (
    message_id, run_id, runtime_type, started_at, status,
    selected_pool, schedule_instance_id, attempt_id,
    attempt_number, parent_attempt_id, owner, lease_expires_at, local_job
) VALUES (%s, %s, %s, %s, 'ACTIVE', %s, %s, %s, %s, %s,
          %s, now() + %s * interval '1 second', %s)
ON CONFLICT (message_id) DO NOTHING
"""
_START_BEFORE = """
INSERT INTO agent_executions (
    message_id, run_id, runtime_type, started_at, status,
    selected_pool, schedule_instance_id, attempt_id,
    attempt_number, parent_attempt_id, owner, lease_expires_at
) VALUES (%s, %s, %s, %s, 'ACTIVE', %s, %s, %s, %s, %s,
          %s, now() + %s * interval '1 second')
ON CONFLICT (message_id) DO NOTHING
"""
_ENDED_ELSEWHERE = """
SELECT message_id, status = 'ACTIVE', CASE WHEN owner = %(owner)s THEN cancellation END
FROM agent_executions
WHERE message_id = ANY(%(ids)s)
  AND (status = 'COMPLETED' OR owner <> %(owner)s OR cancellation IS NOT NULL)
"""
_ENDED_ELSEWHERE_BEFORE = """
SELECT message_id, status = 'ACTIVE', NULL FROM agent_executions
WHERE message_id = ANY(%(ids)s) AND (status = 'COMPLETED' OR owner <> %(owner)s)
"""
_LOCAL_JOB = """
UPDATE agent_executions SET local_job = %s
WHERE message_id = %s AND owner = %s AND status = 'ACTIVE'
"""
_LOCAL_JOB_BEFORE = """
UPDATE agent_executions SET owner = owner
WHERE message_id = %s AND owner = %s AND status = 'ACTIVE'
"""
_COMPLETE = """
UPDATE agent_executions SET status = 'COMPLETED', completed_at = %s, final_outcome = NULL
WHERE message_id = %s AND status = 'ACTIVE'
"""
_COMPLETE_BEFORE = """
UPDATE agent_executions SET status = 'COMPLETED', completed_at = %s
WHERE message_id = %s AND status = 'ACTIVE'
"""


class PostgresExecutionStore:
    def __init__(self, dsn: str, connect=None) -> None:
        self._dsn = dsn
        self._connect = connect or network_connect
        self._outcomes = False
        if connect is not None:
            # Test seam: a psycopg-compatible connection factory.
            self._connection = None
            self._ensure_schema()
        else:
            self._connection = self._connect(dsn, autocommit=True)
            self._ensure_schema()

    def _open(self):
        return self._connect(self._dsn, autocommit=True)

    def _connection_or_reconnect(self):
        if self._connection is None or self._connection.closed:
            self._connection = self._open()
            return self._connection
        # A connection through a load balancer is dropped when idle and does
        # not know it: the first statement after an hour's quiet fails, and
        # an agent that let that failure out crashed on the day's first
        # dispatch. The store is consulted once per dispatch, so a round trip
        # to find out is cheap; a dead connection is replaced, not raised.
        try:
            with self._connection.cursor() as cursor:
                cursor.execute("SELECT 1")
        except psycopg.OperationalError:
            try:
                self._connection.close()
            except Exception:  # noqa: BLE001 - the connection is already gone
                pass
            self._connection = self._open()
        return self._connection

    def _ensure_schema(self) -> None:
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            ensure_relations(cursor, ("agent_executions",), (AGENT_EXECUTIONS_SCHEMA,))
            ensure_journal_index(cursor, "idx_agent_executions_completed_at")
            ensure_journal_index(cursor, "idx_agent_executions_active")
            ensure_journal_outcomes(cursor)

    def _keeps_outcomes(self, cursor) -> bool:
        """Asked until it is so: the Master adds the column to a journal
        whose Agent may not, and may be upgraded after it."""
        if not self._outcomes:
            self._outcomes = journal_keeps_outcomes(cursor)
        return self._outcomes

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
        held: bool = False,
        owner: str = "",
        lease_seconds: Optional[float] = None,
    ) -> ExecutionRecord:
        """The execution, new or as another process has it: whose it is, is
        for the caller to look at (``owner``).

        ``held``: whoever runs the job will say when it starts it
        (``job_starts``); until then it is certain that it did not run."""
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
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            keeps = self._keeps_outcomes(cursor)
            cursor.execute(
                _START if keeps else _START_BEFORE,
                (
                    message_id,
                    run_id,
                    runtime_type.value,
                    started_at.astimezone(timezone.utc),
                    selected_pool,
                    instance_id,
                    resolved_attempt_id,
                    attempt_number,
                    parent_attempt_id,
                    owner,
                    lease_seconds,
                    *((HELD if held else None,) if keeps else ()),
                ),
            )
        record = self.get(message_id)
        if record.runtime_type is not runtime_type:
            raise ValueError("message ID is already assigned to another runtime")
        return record

    def get(self, message_id: str) -> ExecutionRecord:
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(_GET if self._keeps_outcomes(cursor) else _GET_BEFORE, (message_id,))
            row = cursor.fetchone()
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
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE agent_executions SET remote_handle = %s
                WHERE message_id = %s AND runtime_type = %s AND status = 'ACTIVE'
                  AND (remote_handle IS NULL OR remote_handle = %s)
                """,
                (handle, message_id, runtime_type.value, handle),
            )
            if cursor.rowcount != 1:
                existing = self.get(message_id)
                if existing.remote_handle != handle:
                    raise ValueError("execution already has a different remote handle")
        return self.get(message_id)

    def set_local_job(self, message_id: str, owner: str, value: Optional[str]) -> bool:
        """Say what the local job came to. False, and nothing is written,
        when the execution is over or another process has it."""
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            if self._keeps_outcomes(cursor):
                cursor.execute(_LOCAL_JOB, (value, message_id, owner))
            else:
                cursor.execute(_LOCAL_JOB_BEFORE, (message_id, owner))
            return cursor.rowcount == 1

    def claim(self, message_id: str, owner: str, lease_seconds: float) -> bool:
        """Take an execution another Agent process had. False while that one
        still renews its lease; whoever is first of two gets it."""
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE agent_executions
                SET owner = %s, lease_expires_at = now() + %s * interval '1 second'
                WHERE message_id = %s AND status = 'ACTIVE'
                  AND (owner IN ('', %s) OR lease_expires_at IS NULL OR lease_expires_at <= now())
                """,
                (owner, lease_seconds, message_id, owner),
            )
            return cursor.rowcount == 1

    def watch_arrivals(self, agent_id: str) -> WatchArrivals:
        """What the Agent's file watches have run for, by this connection."""
        return WatchArrivals(lambda: self._connection_or_reconnect().cursor(), agent_id)

    def renew(self, owner: str, lease_seconds: float) -> None:
        """Hold on to what is still this process's. What another has taken
        since stays with that one."""
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                "UPDATE agent_executions SET lease_expires_at = now() + %s * interval '1 second' "
                "WHERE owner = %s AND status = 'ACTIVE'", (lease_seconds, owner))

    def give_back(self, message_id: str, owner: str) -> None:
        """Let another process have it at once."""
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                "UPDATE agent_executions SET owner = '', lease_expires_at = NULL "
                "WHERE message_id = %s AND owner = %s AND status = 'ACTIVE'", (message_id, owner))

    def request_cancellation(self, message_id: str, command: bytes) -> bool:
        """Leave a cancellation for the process that has the execution. False
        when the journal can't keep it or the execution is over."""
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            if not self._keeps_outcomes(cursor):
                return False
            cursor.execute(
                "UPDATE agent_executions SET cancellation = COALESCE(cancellation, %s) "
                "WHERE message_id = %s AND status = 'ACTIVE'", (command, message_id))
            return cursor.rowcount == 1

    def ended_elsewhere(self, message_ids: Sequence[str], owner: str) -> List[Tuple[str, bool, Optional[bytes]]]:
        """Those of the executions whose job is to end here without having
        done so: whether the execution still goes on, and the cancellation
        left for it. Neither, or no cancellation: another process ended it,
        or has it now."""
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                _ENDED_ELSEWHERE if self._keeps_outcomes(cursor) else _ENDED_ELSEWHERE_BEFORE,
                {"ids": list(message_ids), "owner": owner})
            return [(row[0], row[1], None if row[2] is None else bytes(row[2])) for row in cursor.fetchall()]

    def finish(self, message_id: str, outcome: bytes) -> Optional[bytes]:
        """Keep how the execution ended until it is published; returns what
        to publish. That is another process's outcome if it was here first: a
        dispatch ends once. None: it has ended, and that is published."""
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            if not self._keeps_outcomes(cursor):
                cursor.execute(
                    "SELECT 1 FROM agent_executions WHERE message_id = %s AND status = 'COMPLETED'", (message_id,))
                return None if cursor.fetchone() is not None else outcome
            cursor.execute(
                """
                UPDATE agent_executions SET final_outcome = COALESCE(final_outcome, %s)
                WHERE message_id = %s AND status = 'ACTIVE'
                RETURNING final_outcome
                """,
                (outcome, message_id),
            )
            row = cursor.fetchone()
            if row is not None:
                return bytes(row[0])
            cursor.execute("SELECT 1 FROM agent_executions WHERE message_id = %s", (message_id,))
            return None if cursor.fetchone() is not None else outcome

    def complete(self, message_id: str, completed_at: datetime) -> ExecutionRecord:
        if completed_at.tzinfo is None:
            raise ValueError("completion timestamp must be timezone-aware")
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                _COMPLETE if self._keeps_outcomes(cursor) else _COMPLETE_BEFORE,
                (completed_at.astimezone(timezone.utc), message_id),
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
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE agent_executions
                SET resume_pool = %s, checkpoint_ref = %s,
                    preemption_count = preemption_count + 1,
                    preemption_reason = %s
                WHERE message_id = %s AND status = 'ACTIVE'
                """,
                (resume_pool, checkpoint_ref, reason, message_id),
            )
            if cursor.rowcount != 1:
                raise ValueError("execution is not active")
        return self.get(message_id)

    def mark_resumed(self, message_id: str, selected_pool: str) -> ExecutionRecord:
        if not selected_pool.strip():
            raise ValueError("selected pool is required")
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE agent_executions
                SET selected_pool = %s, resume_pool = NULL
                WHERE message_id = %s AND status = 'ACTIVE'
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
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM agent_executions
                WHERE ctid = ANY (ARRAY(
                    SELECT ctid FROM agent_executions
                    WHERE status = 'COMPLETED' AND completed_at < %s
                    ORDER BY completed_at ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                ))
                """,
                (before.astimezone(timezone.utc), limit),
            )
            return cursor.rowcount

    def close(self) -> None:
        if self._connection is not None and not self._connection.closed:
            self._connection.close()

    @staticmethod
    def _record(row) -> ExecutionRecord:
        return ExecutionRecord(
            message_id=row[0],
            run_id=row[1],
            runtime_type=RuntimeType(row[2]),
            started_at=row[3],
            status=row[4],
            remote_handle=row[5],
            completed_at=row[6],
            selected_pool=row[7],
            resume_pool=row[8],
            checkpoint_ref=row[9],
            preemption_count=row[10],
            preemption_reason=row[11],
            schedule_instance_id=row[12] or row[1],
            attempt_id=row[13] or derive_attempt_id(row[12] or row[1], row[14] or 0),
            attempt_number=row[14] or 0,
            parent_attempt_id=row[15],
            owner=row[16],
            lease_over=row[17],
            final_outcome=None if row[18] is None else bytes(row[18]),
            local_job=row[19],
            cancellation=None if row[20] is None else bytes(row[20]),
        )
