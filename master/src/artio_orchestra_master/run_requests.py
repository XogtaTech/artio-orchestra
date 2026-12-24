import json
from dataclasses import dataclass, field
from datetime import datetime, timedelta, timezone
from threading import RLock
from typing import Iterable, List, Mapping, Optional, Tuple

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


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


class PostgresRunRequestStore:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "run-requests")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def enqueue(self, request: RunRequest) -> RunRequest:
        if request.requested_at.tzinfo is None:
            raise ValueError("run request timestamp must be timezone-aware")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT INTO run_requests (
                    request_id, project_id, job_id, requested_by, requested_at, status, parameters
                ) VALUES (%s, %s, %s, %s, %s, 'PENDING', %s)
                ON CONFLICT DO NOTHING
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
                FROM run_requests WHERE request_id = %s
                """,
                (request_id,),
            ).fetchone()
        if row is None:
            raise KeyError("unknown run request")
        return _request_from_row(row)

    def pending(
        self,
        limit: int = 100,
        jobs: Optional[Iterable[Tuple[str, str]]] = None,
        known: Optional[Iterable[Tuple[str, str]]] = None,
    ) -> List[RunRequest]:
        """Requests still to dispatch, oldest first.

        A scheduler holding only some scheduling units names their jobs as
        (project, job) pairs, and gets only requests for those. It passes
        ``known``, every scheduled job, when it also holds the fallback unit:
        a request for a job outside that list then comes to it too, to be
        rejected as unknown. The filter is in the query, not applied to what
        it returns, so a replica is never handed a page of other replicas'
        requests while its own wait behind them.
        """
        if jobs is None:
            with self._lock:
                rows = self._connection.execute(
                    """
                    SELECT request_id, project_id, job_id, requested_by, requested_at, parameters
                    FROM run_requests WHERE status IN ('PENDING', 'CLAIMED')
                    ORDER BY requested_at, request_id LIMIT %s
                    """,
                    (limit,),
                ).fetchall()
            return [_request_from_row(row) for row in rows]
        jobs = list(jobs)
        known = list(known) if known is not None else None
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT request_id, project_id, job_id, requested_by, requested_at, parameters
                FROM run_requests r
                WHERE status IN ('PENDING', 'CLAIMED') AND (
                    (r.project_id, r.job_id) IN (
                        SELECT * FROM unnest(%s::text[], %s::text[])
                    )
                    OR (
                        %s AND (r.project_id, r.job_id) NOT IN (
                            SELECT * FROM unnest(%s::text[], %s::text[])
                        )
                    )
                )
                ORDER BY requested_at, request_id LIMIT %s
                """,
                (
                    [project for project, _ in jobs],
                    [job for _, job in jobs],
                    known is not None,
                    [project for project, _ in known or ()],
                    [job for _, job in known or ()],
                    limit,
                ),
            ).fetchall()
        return [_request_from_row(row) for row in rows]

    def list_for_project(self, project_id: str, limit: int = 100) -> List[RunRequestStatus]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT request_id, project_id, job_id, requested_by, requested_at,
                       status, message_id, correlation_id, dispatched_at
                FROM run_requests WHERE project_id = %s
                ORDER BY requested_at DESC, request_id DESC LIMIT %s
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

    def claim(self, request_id: str, lease_seconds: int = 60) -> bool:
        """Take a pending request, or one whose claim has outlived its lease.

        A claim held by a live scheduler is not taken: with schedulers
        partitioned by Agent, two can briefly evaluate the same unit during a
        hand-over, and a claim that could be taken from a live holder let both
        dispatch the same request. The lease is what still lets a request
        claimed by a scheduler that died be picked up again. A claim recorded
        before claimed_at existed counts as expired."""
        now = datetime.now(timezone.utc)
        expired = now - timedelta(seconds=lease_seconds)
        with self._lock:
            cursor = self._connection.execute_atomic(
                """
                UPDATE run_requests SET status = 'CLAIMED', claimed_at = %s
                WHERE request_id = %s
                  AND (status = 'PENDING'
                       OR (status = 'CLAIMED' AND (claimed_at IS NULL OR claimed_at <= %s)))
                """,
                (now.isoformat(), request_id, expired.isoformat()),
            )
        return cursor.rowcount == 1

    def complete(self, request_id: str, message_id: str, correlation_id: str) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE run_requests
                SET status = 'DISPATCHED', message_id = %s, correlation_id = %s, dispatched_at = %s
                WHERE request_id = %s AND status = 'CLAIMED'
                """,
                (message_id, correlation_id, datetime.now(timezone.utc).isoformat(), request_id),
            )
            if cursor.rowcount != 1:
                raise ValueError("run request claim is not active")

    def release(self, request_id: str) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                "UPDATE run_requests SET status = 'PENDING' WHERE request_id = %s AND status = 'CLAIMED'",
                (request_id,),
            )

    def reject(self, request_id: str) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                "UPDATE run_requests SET status = 'REJECTED' WHERE request_id = %s AND status = 'CLAIMED'",
                (request_id,),
            )
            if cursor.rowcount != 1:
                raise ValueError("run request claim is not active")

    def cancel(self, project_id: str, request_id: str) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE run_requests SET status = 'CANCELLED'
                WHERE project_id = %s AND request_id = %s AND status = 'PENDING'
                """,
                (project_id, request_id),
            )
            if cursor.rowcount == 1:
                return
            row = self._connection.execute(
                "SELECT status FROM run_requests WHERE project_id = %s AND request_id = %s",
                (project_id, request_id),
            ).fetchone()
            if row is None:
                raise KeyError("unknown run request")
            raise ValueError("run request cannot be cancelled from {}".format(row[0]))

    def purge_settled(self, before: datetime, limit: int = 1000) -> int:
        """Remove requests dispatched, rejected or cancelled long ago. One
        still to dispatch stays whatever its age."""
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            return self._connection.execute(
                """
                DELETE FROM run_requests
                WHERE ctid = ANY (ARRAY(
                    SELECT ctid FROM run_requests
                    WHERE status IN ('DISPATCHED', 'REJECTED', 'CANCELLED')
                      AND COALESCE(dispatched_at, requested_at) < %s
                    ORDER BY COALESCE(dispatched_at, requested_at) ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                ))
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            ).rowcount

    def close(self) -> None:
        self._connection.close()

def _request_from_row(row) -> RunRequest:
    parameters = json.loads(row[5]) if len(row) > 5 and row[5] else {}
    return RunRequest(row[0], row[1], row[2], row[3], datetime.fromisoformat(row[4]), parameters)
