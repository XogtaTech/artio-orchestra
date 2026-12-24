"""PostgreSQL managed-invocation results shared by all replicas of an agent.

It lives in the shared bus database so synchronous invocation outcomes
(Lambda ``RequestResponse``, Azure Functions HTTP) survive pod rescheduling,
not just process restarts.
"""

from datetime import datetime, timezone
from typing import Optional

import psycopg

from artio_orchestra_agent.drivers import DriverResult
from artio_orchestra_kafka.postgres_schema import (
    AGENT_EXECUTIONS_SCHEMA,
    AGENT_MANAGED_RESULTS_SCHEMA,
    ensure_journal_index,
    ensure_relations,
)
from artio_orchestra_agent.managed_results import decode_result, encode_result

_RELATIONS = ("agent_managed_results",)


class PostgresManagedResultStore:
    """Durable results for synchronous managed invocations.

    Lambda ``RequestResponse`` and Azure Functions HTTP calls return their
    outcome in the invoke response itself. Persisting it here before the
    submit handle is handed back means an agent restart between submit and
    finalize can still deliver the terminal result instead of losing it with
    the process heap.
    """

    def __init__(self, dsn: str, connect=None) -> None:
        if not dsn.strip():
            raise ValueError("PostgreSQL DSN is required")
        self._dsn = dsn
        self._connect = connect or psycopg.connect
        if connect is not None:
            self._connection = None
            self._ensure_schema()
        else:
            self._connection = self._open()
            self._ensure_schema()

    def _open(self):
        return self._connect(self._dsn, autocommit=True)

    def _connection_or_reconnect(self):
        if self._connection is None or self._connection.closed:
            self._connection = self._open()
        return self._connection

    def _ensure_schema(self) -> None:
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            ensure_relations(cursor, _RELATIONS, (AGENT_MANAGED_RESULTS_SCHEMA,))
            ensure_journal_index(cursor, "idx_agent_managed_results_created_at")
            # The purge reads it.
            ensure_relations(cursor, ("agent_executions",), (AGENT_EXECUTIONS_SCHEMA,))

    def put(self, handle: str, result: DriverResult) -> None:
        if not handle.strip():
            raise ValueError("managed result handle is required")
        connection = self._connection_or_reconnect()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    INSERT INTO agent_managed_results (handle, result, created_at)
                    VALUES (%s, %s, %s)
                    ON CONFLICT (handle) DO UPDATE SET
                        result = EXCLUDED.result,
                        created_at = EXCLUDED.created_at
                    """,
                    (handle, encode_result(result), datetime.now(timezone.utc)),
                )
        except Exception:
            if not connection.closed:
                connection.rollback()
            raise

    def peek(self, handle: str) -> Optional[DriverResult]:
        connection = self._connection_or_reconnect()
        with connection.cursor() as cursor:
            cursor.execute(
                "SELECT result FROM agent_managed_results WHERE handle = %s",
                (handle,),
            )
            row = cursor.fetchone()
        return decode_result(row[0]) if row is not None else None

    def pop(self, handle: str) -> Optional[DriverResult]:
        result = self.peek(handle)
        if result is not None:
            connection = self._connection_or_reconnect()
            with connection.cursor() as cursor:
                cursor.execute(
                    "DELETE FROM agent_managed_results WHERE handle = %s",
                    (handle,),
                )
        return result

    def purge_completed(self, before: datetime, limit: int = 1000) -> int:
        """Remove old results that no execution still under way names.

        An execution reads its result by the handle in the journal until it
        completes, however long the Agent was away; nothing reads it after.
        """
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        connection = self._connection_or_reconnect()
        try:
            with connection.cursor() as cursor:
                cursor.execute(
                    """
                    DELETE FROM agent_managed_results
                    WHERE ctid = ANY (ARRAY(
                        SELECT r.ctid FROM agent_managed_results r
                        WHERE r.created_at < %s
                          AND r.handle NOT IN (
                              SELECT e.remote_handle FROM agent_executions e
                              WHERE e.status = 'ACTIVE' AND e.remote_handle IS NOT NULL
                          )
                        ORDER BY r.created_at ASC
                        LIMIT %s
                        FOR UPDATE OF r SKIP LOCKED
                    ))
                    """,
                    (before.astimezone(timezone.utc), limit),
                )
                return cursor.rowcount
        except Exception:
            if not connection.closed:
                connection.rollback()
            raise

    def close(self) -> None:
        if self._connection is not None and not self._connection.closed:
            self._connection.close()
