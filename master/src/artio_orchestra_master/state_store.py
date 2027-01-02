import json
from dataclasses import dataclass, field
from datetime import datetime, timezone
from threading import RLock
from typing import Any, Dict, FrozenSet, List, Mapping, Optional, Sequence, Tuple
from uuid import uuid4

from artio_orchestra_core import Outcome, OutcomeStatus
from artio_orchestra_identity.own_link import egress_proxy_attribute
from artio_orchestra_master.scheduler import SchedulerState
from artio_orchestra_master.postgres import PostgresConnection, PostgresRow
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


@dataclass(frozen=True)
class RunAttemptRecord:
    attempt_id: str
    attempt_number: int
    parent_attempt_id: Optional[str]
    status: OutcomeStatus
    started_at: Optional[datetime]
    ended_at: Optional[datetime]
    duration_ms: Optional[int]
    exit_code: Optional[int]
    error: Optional[str]
    updated_at: datetime


@dataclass(frozen=True)
class RunRecord:
    project_id: str
    job_id: str
    run_id: str
    correlation_id: str
    status: OutcomeStatus
    started_at: Optional[datetime]
    ended_at: Optional[datetime]
    duration_ms: Optional[int]
    exit_code: Optional[int]
    error: Optional[str]
    metrics: Dict[str, float]
    outputs: Dict[str, str]
    artifact_refs: List[str]
    produced_datasets: List[str]
    downstream_signals: List[str]
    updated_at: datetime
    attempts: List[RunAttemptRecord] = field(default_factory=list)
    # The run's evidence: artio_orchestra_master.run_evidence.summary.
    evidence: Optional[Dict[str, Any]] = None
    # The egress proxy (redacted scheme://host:port) the Agent ran it with; None when direct.
    proxy: Optional[str] = None


def _egress_proxy(outcome: Outcome) -> Optional[str]:
    """The egress proxy (redacted scheme://host:port) an outcome's Agent recorded."""
    payload = outcome.envelope.extra_attributes
    if not payload:
        return None
    try:
        document = json.loads(payload)
    except (UnicodeDecodeError, json.JSONDecodeError):
        return None
    return egress_proxy_attribute(document) if isinstance(document, dict) else None


class PostgresSchedulerStateStore:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "scheduler-state")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def record_event(
        self,
        project_id: str,
        event_key: str,
        occurrence_id: Optional[str] = None,
        at: Optional[datetime] = None,
    ) -> str:
        if not project_id.strip() or not event_key.strip():
            raise ValueError("project_id and event_key are required")
        occurrence = occurrence_id or str(uuid4())
        created_at = at or datetime.now(timezone.utc)
        if created_at.tzinfo is None:
            raise ValueError("event time must be timezone-aware")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT INTO scheduler_events (
                    project_id, event_key, occurrence_id, created_at
                ) VALUES (%s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (project_id, event_key, occurrence, created_at.isoformat()),
            )
            if cursor.rowcount == 0:
                existing = self._connection.execute(
                    """
                    SELECT event_key FROM scheduler_events
                    WHERE project_id = %s AND occurrence_id = %s
                    """,
                    (project_id, occurrence),
                ).fetchone()
                if existing["event_key"] != event_key:
                    raise ValueError("event occurrence ID is already used by another event key")
        return occurrence

    def current_state(self) -> SchedulerState:
        with self._lock:
            event_rows = self._connection.execute(
                """
                SELECT DISTINCT project_id, event_key FROM scheduler_events
                WHERE consumed_at IS NULL
                """
            ).fetchall()
            outcome_rows = self._connection.execute(
                "SELECT * FROM scheduler_job_outcomes"
            ).fetchall()
            inflight_rows = self._connection.execute(
                "SELECT project_id, job_id, COUNT(*) AS n FROM scheduler_inflight GROUP BY project_id, job_id"
            ).fetchall()
            signal_rows = self._connection.execute(
                "SELECT project_id, signal FROM scheduler_signals"
            ).fetchall()
            resource_rows = self._connection.execute(
                """
                SELECT resources.project_id, resources.resource,
                       resources.capacity - COALESCE(SUM(
                           CASE WHEN reservations.released_at IS NULL
                                THEN reservations.amount ELSE 0 END
                       ), 0) AS available
                FROM scheduler_resources AS resources
                LEFT JOIN scheduler_resource_reservations AS reservations
                                    ON reservations.project_id = resources.project_id
                                 AND reservations.resource = resources.resource
                                GROUP BY resources.project_id, resources.resource, resources.capacity
                """
            ).fetchall()
        return SchedulerState(
            outcomes={
                (row["project_id"], row["job_id"]): OutcomeStatus(row["status"])
                for row in outcome_rows
            },
            outcome_times={
                (row["project_id"], row["job_id"]): datetime.fromisoformat(row["observed_at"])
                for row in outcome_rows
            },
            exit_codes={
                (row["project_id"], row["job_id"]): row["exit_code"]
                for row in outcome_rows if row["exit_code"] is not None
            },
            outcome_outputs={
                (row["project_id"], row["job_id"]): _outputs_of(row)
                for row in outcome_rows
            },
            project_signals=frozenset(
                (row["project_id"], row["signal"]) for row in signal_rows
            ),
            project_events=frozenset(
                (row["project_id"], row["event_key"]) for row in event_rows
            ),
            project_resources={
                (row["project_id"], row["resource"]): row["available"]
                for row in resource_rows
            },
            # What max_concurrent counts: dispatches with no final outcome
            # yet — recorded at dispatch, cleared by the outcome that ends
            # them. A watcher holding a slot is in flight; it is not the
            # job's latest outcome, so a dependent of the job still sees the
            # last run that actually happened.
            running_jobs={
                (row["project_id"], row["job_id"]): int(row["n"])
                for row in inflight_rows
            },
        )

    def record_dispatch(self, project_id: str, job_id: str, message_id: str, at: datetime) -> None:
        """Hold the job's concurrency slot from the moment of dispatch.

        Between the dispatch and the Agent's outcome the job held no slot,
        and a schedule with nothing else gating it — a file watch — was
        dispatched again on every evaluation in that window."""
        normalized = at.astimezone(timezone.utc).isoformat()
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO scheduler_inflight (message_id, project_id, job_id, dispatched_at)
                VALUES (%s, %s, %s, %s)
                ON CONFLICT(message_id) DO NOTHING
                """,
                (message_id, project_id, job_id, normalized),
            )

    def forget_dispatch(self, message_id: str) -> None:
        """Give back the slot of a dispatch that was not made after all."""
        with self._lock, self._connection:
            self._connection.execute("DELETE FROM scheduler_inflight WHERE message_id = %s", (message_id,))

    def inflight(self, project_id: str, job_id: str) -> int:
        """How many of the job's dispatches have no final outcome yet:
        dispatched and not started, or running."""
        with self._lock:
            row = self._connection.execute(
                "SELECT COUNT(*) AS n FROM scheduler_inflight WHERE project_id = %s AND job_id = %s",
                (project_id, job_id),
            ).fetchone()
        return int(row["n"])

    def list_active_events(self, project_id: str) -> List[Tuple[str, str, datetime]]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT event_key, occurrence_id, created_at
                FROM scheduler_events
                WHERE project_id = %s AND consumed_at IS NULL
                ORDER BY created_at DESC, occurrence_id
                """,
                (project_id,),
            ).fetchall()
        return [
            (row["event_key"], row["occurrence_id"], datetime.fromisoformat(row["created_at"]))
            for row in rows
        ]

    def record_outcome(self, outcome: Outcome, evidence: Optional[Mapping[str, Any]] = None) -> bool:
        with self._lock, self._connection:
            return self._record_outcome(outcome, evidence)

    def resolve_committed_pending(self, outcome: Outcome, evidence: Mapping[str, Any]) -> bool:
        """Record a committed-pending run's delivered evidence as its final
        outcome — only while the run is still COMMITTED_PENDING on the same
        dispatch and attempt. Returns False, recording nothing, otherwise."""
        with self._lock, self._connection:
            row = self._connection.execute(
                """
                SELECT status, correlation_id, evidence_json FROM scheduler_runs
                WHERE project_id = %s AND run_id = %s
                FOR UPDATE
                """,
                (outcome.envelope.project_id, outcome.run_id),
            ).fetchone()
            if (
                row is None
                or row["status"] != OutcomeStatus.COMMITTED_PENDING.value
                or row["correlation_id"] != outcome.envelope.correlation_id
            ):
                return False
            previous = json.loads(row["evidence_json"]) if row["evidence_json"] else {}
            if previous.get("attempt_id") not in (None, outcome.attempt_id):
                return False
            return self._record_outcome(outcome, evidence)

    def record_evidence_rejection(
        self, project_id: str, run_id: str, correlation_id: str, reason: str
    ) -> bool:
        """Say on a committed-pending run why its delivered evidence was
        refused. Nothing else of the run changes."""
        with self._lock, self._connection:
            row = self._connection.execute(
                """
                SELECT evidence_json FROM scheduler_runs
                WHERE project_id = %s AND run_id = %s AND correlation_id = %s
                  AND status = 'COMMITTED_PENDING'
                FOR UPDATE
                """,
                (project_id, run_id, correlation_id),
            ).fetchone()
            if row is None:
                return False
            evidence = json.loads(row["evidence_json"]) if row["evidence_json"] else {}
            evidence["evidence"] = "REJECTED"
            evidence["run_state"] = {**(evidence.get("run_state") or {}), "evidence_error": reason[:4096]}
            self._connection.execute(
                "UPDATE scheduler_runs SET evidence_json = %s WHERE project_id = %s AND run_id = %s",
                (json.dumps(evidence, sort_keys=True), project_id, run_id),
            )
            return True

    def _not_before_its_earlier_attempts(self, outcome: Outcome, observed_at: datetime) -> datetime:
        """A retry comes after the attempt it retries, whatever the clock of
        the host it ran on says: an outcome that looks older than what is
        recorded is passed over, and a retry that succeeded in a minute, on a
        host two minutes behind, left its run failed."""
        if not outcome.attempt_number:
            return observed_at
        row = self._connection.execute(
            """
            SELECT updated_at FROM scheduler_run_attempts
            WHERE project_id = %s AND schedule_instance_id = %s AND attempt_number < %s
            ORDER BY attempt_number DESC LIMIT 1
            """,
            (outcome.envelope.project_id, outcome.schedule_instance_id, outcome.attempt_number),
        ).fetchone()
        return observed_at if row is None else max(observed_at, datetime.fromisoformat(row["updated_at"]))

    def _record_outcome(self, outcome: Outcome, evidence: Optional[Mapping[str, Any]]) -> bool:
        project_id = outcome.envelope.project_id
        observed_at = self._not_before_its_earlier_attempts(
            outcome, outcome.ended_at or outcome.started_at or outcome.envelope.timestamp)
        normalized = observed_at.astimezone(timezone.utc).isoformat()
        inserted = self._connection.execute(
            """
            INSERT INTO scheduler_outcome_messages (
                message_id, project_id, job_id, observed_at
            ) VALUES (%s, %s, %s, %s)
            ON CONFLICT DO NOTHING
            """,
            (outcome.envelope.message_id, project_id, outcome.job_id, normalized),
        )
        if inserted.rowcount == 0:
            return False
        if outcome.status is not OutcomeStatus.RUNNING:
            self._connection.execute(
                "DELETE FROM scheduler_inflight WHERE message_id = %s",
                (outcome.envelope.correlation_id,),
            )
        if outcome.status is OutcomeStatus.SKIPPED:
            # Nothing ran: a watch that expired, a duplicate watcher. The
            # job's last real outcome stands for its dependents.
            return True
        self._connection.execute(
            """
            INSERT INTO scheduler_job_outcomes (
                project_id, job_id, status, observed_at, exit_code, outputs_json
            ) VALUES (%s, %s, %s, %s, %s, %s)
            ON CONFLICT(project_id, job_id) DO UPDATE SET
                status = excluded.status,
                observed_at = excluded.observed_at,
                exit_code = excluded.exit_code,
                outputs_json = excluded.outputs_json
            WHERE excluded.observed_at >= scheduler_job_outcomes.observed_at
            """,
            (project_id, outcome.job_id, outcome.status.value, normalized, outcome.exit_code,
             json.dumps(dict(outcome.outputs or {}), sort_keys=True)),
        )
        # A committed-pending run raises no signal: what waits on it waits
        # until its evidence arrives, which records the signals then.
        signals = (
            () if outcome.status is OutcomeStatus.COMMITTED_PENDING
            else outcome.downstream_signals
        )
        self._connection.executemany(
            """
            INSERT INTO scheduler_signals (project_id, signal, produced_at)
            VALUES (%s, %s, %s)
            ON CONFLICT(project_id, signal) DO UPDATE SET produced_at = excluded.produced_at
            """,
            ((project_id, signal, normalized) for signal in signals),
        )
        self._connection.execute(
            """
            INSERT INTO scheduler_run_attempts (
                project_id, schedule_instance_id, attempt_id, attempt_number,
                parent_attempt_id, status, started_at, ended_at, duration_ms,
                exit_code, error, updated_at
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT(project_id, attempt_id) DO UPDATE SET
                status = excluded.status,
                started_at = COALESCE(excluded.started_at, scheduler_run_attempts.started_at),
                ended_at = excluded.ended_at,
                duration_ms = excluded.duration_ms,
                exit_code = excluded.exit_code,
                error = excluded.error,
                updated_at = excluded.updated_at
            WHERE excluded.updated_at >= scheduler_run_attempts.updated_at
            """,
            (
                project_id,
                outcome.schedule_instance_id,
                outcome.attempt_id,
                outcome.attempt_number,
                outcome.parent_attempt_id,
                outcome.status.value,
                outcome.started_at.astimezone(timezone.utc).isoformat()
                if outcome.started_at else None,
                outcome.ended_at.astimezone(timezone.utc).isoformat()
                if outcome.ended_at else None,
                outcome.duration_ms,
                outcome.exit_code,
                outcome.error,
                normalized,
            ),
        )
        self._connection.execute(
            """
            INSERT INTO scheduler_runs (
                project_id, run_id, job_id, correlation_id, status,
                started_at, ended_at, duration_ms, exit_code, error,
                metrics_json, outputs_json, artifact_refs_json,
                produced_datasets_json, downstream_signals_json, updated_at,
                evidence_json, egress_proxy
            ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT(project_id, run_id) DO UPDATE SET
                job_id = excluded.job_id,
                correlation_id = excluded.correlation_id,
                status = excluded.status,
                started_at = COALESCE(excluded.started_at, scheduler_runs.started_at),
                ended_at = excluded.ended_at,
                duration_ms = excluded.duration_ms,
                exit_code = excluded.exit_code,
                error = excluded.error,
                metrics_json = excluded.metrics_json,
                outputs_json = excluded.outputs_json,
                artifact_refs_json = excluded.artifact_refs_json,
                produced_datasets_json = excluded.produced_datasets_json,
                downstream_signals_json = excluded.downstream_signals_json,
                updated_at = excluded.updated_at,
                evidence_json = COALESCE(excluded.evidence_json, scheduler_runs.evidence_json),
                -- Progress outcomes carry no record of the proxy; a final one does.
                egress_proxy = CASE WHEN excluded.status = 'RUNNING'
                    THEN scheduler_runs.egress_proxy ELSE excluded.egress_proxy END
            WHERE excluded.updated_at >= scheduler_runs.updated_at
            """,
            (
                project_id,
                outcome.run_id,
                outcome.job_id,
                outcome.envelope.correlation_id,
                outcome.status.value,
                outcome.started_at.astimezone(timezone.utc).isoformat()
                if outcome.started_at else None,
                outcome.ended_at.astimezone(timezone.utc).isoformat()
                if outcome.ended_at else None,
                outcome.duration_ms,
                outcome.exit_code,
                outcome.error,
                json.dumps(outcome.metrics, sort_keys=True),
                json.dumps(outcome.outputs, sort_keys=True),
                json.dumps(outcome.artifact_refs),
                json.dumps(outcome.produced_datasets),
                json.dumps(outcome.downstream_signals),
                normalized,
                json.dumps(dict(evidence), sort_keys=True) if evidence is not None else None,
                _egress_proxy(outcome),
            ),
        )
        if outcome.envelope.message_type.value == "OUTCOME_FINAL":
            self._connection.execute(
                """
                UPDATE scheduler_resource_reservations SET released_at = %s
                WHERE message_id = %s AND released_at IS NULL
                """,
                (normalized, outcome.envelope.correlation_id),
            )
        return True

    def list_runs(
        self,
        project_id: str,
        limit: int = 100,
        job_id: Optional[str] = None,
    ) -> List[RunRecord]:
        if limit < 1 or limit > 1000:
            raise ValueError("run limit must be between 1 and 1000")
        query = "SELECT * FROM scheduler_runs WHERE project_id = %s"
        parameters: List[object] = [project_id]
        if job_id is not None:
            query += " AND job_id = %s"
            parameters.append(job_id)
        query += " ORDER BY updated_at DESC, run_id DESC LIMIT %s"
        parameters.append(limit)
        with self._lock:
            rows = self._connection.execute(query, parameters).fetchall()
        return [self._run_from_row(row) for row in rows]

    def get_run(self, project_id: str, run_id: str) -> RunRecord:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM scheduler_runs WHERE project_id = %s AND run_id = %s",
                (project_id, run_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown run: {}/{}".format(project_id, run_id))
        return self._run_from_row(row)

    def purge_runs(self, before: datetime, limit: int = 1000) -> int:
        """Remove finished runs, each with its attempts; returns the runs.

        A committed-pending run is not finished, however old: its evidence is
        delivered to this row, and until then the jobs that depend on it wait.
        """
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            row = self._connection.execute(
                """
                WITH purged AS (
                    DELETE FROM scheduler_runs
                    WHERE ctid = ANY (ARRAY(
                        SELECT ctid FROM scheduler_runs
                        WHERE ended_at IS NOT NULL AND ended_at < %s
                          AND status <> 'COMMITTED_PENDING'
                        ORDER BY ended_at ASC, run_id ASC
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                    ))
                    RETURNING project_id, run_id
                ), attempts AS (
                    DELETE FROM scheduler_run_attempts a
                    USING purged
                    WHERE a.project_id = purged.project_id
                      AND a.schedule_instance_id = purged.run_id
                )
                SELECT count(*) FROM purged
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            ).fetchone()
            return int(row[0])

    def purge_orphaned_attempts(self, before: datetime, limit: int = 1000) -> int:
        """Remove old attempts whose run is gone: versions before v1.6.7
        purged a run and left them, and nothing reads them without it.

        An attempt is written in its run's transaction, so one without a run
        is never waiting for it. Attempts newer than the oldest finished run
        are left for later, so that a backlog of runs, whose attempts go with
        them, is not read here.
        """
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM scheduler_run_attempts
                WHERE ctid = ANY (ARRAY(
                    SELECT a.ctid FROM scheduler_run_attempts a
                    WHERE a.updated_at < LEAST(%s, (
                        SELECT min(ended_at) FROM scheduler_runs WHERE status <> 'COMMITTED_PENDING'
                    ))
                      AND NOT EXISTS (
                          SELECT 1 FROM scheduler_runs r
                          WHERE r.project_id = a.project_id AND r.run_id = a.schedule_instance_id
                      )
                    ORDER BY a.updated_at ASC
                    LIMIT %s
                    FOR UPDATE OF a SKIP LOCKED
                ))
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            )
            return cursor.rowcount

    def _run_from_row(self, row: PostgresRow) -> RunRecord:
        def timestamp(name: str) -> Optional[datetime]:
            return datetime.fromisoformat(row[name]) if row[name] else None

        return RunRecord(
            project_id=row["project_id"],
            job_id=row["job_id"],
            run_id=row["run_id"],
            correlation_id=row["correlation_id"],
            status=OutcomeStatus(row["status"]),
            started_at=timestamp("started_at"),
            ended_at=timestamp("ended_at"),
            duration_ms=row["duration_ms"],
            exit_code=row["exit_code"],
            error=row["error"],
            metrics=json.loads(row["metrics_json"]),
            outputs=json.loads(row["outputs_json"]),
            artifact_refs=json.loads(row["artifact_refs_json"]),
            produced_datasets=json.loads(row["produced_datasets_json"]),
            downstream_signals=json.loads(row["downstream_signals_json"]),
            updated_at=datetime.fromisoformat(row["updated_at"]),
            attempts=self._attempts_for(row["project_id"], row["run_id"]),
            evidence=json.loads(row["evidence_json"]) if row["evidence_json"] else None,
            proxy=row["egress_proxy"],
        )

    def _attempts_for(self, project_id: str, schedule_instance_id: str) -> List[RunAttemptRecord]:
        rows = self._connection.execute(
            """
            SELECT * FROM scheduler_run_attempts
            WHERE project_id = %s AND schedule_instance_id = %s
            ORDER BY attempt_number ASC
            """,
            (project_id, schedule_instance_id),
        ).fetchall()
        return [
            RunAttemptRecord(
                attempt_id=row["attempt_id"],
                attempt_number=row["attempt_number"],
                parent_attempt_id=row["parent_attempt_id"],
                status=OutcomeStatus(row["status"]),
                started_at=datetime.fromisoformat(row["started_at"])
                if row["started_at"] else None,
                ended_at=datetime.fromisoformat(row["ended_at"])
                if row["ended_at"] else None,
                duration_ms=row["duration_ms"],
                exit_code=row["exit_code"],
                error=row["error"],
                updated_at=datetime.fromisoformat(row["updated_at"]),
            )
            for row in rows
        ]

    def set_resource_capacity(self, project_id: str, resource: str, capacity: int) -> None:
        if not project_id.strip() or not resource.strip() or capacity < 0:
            raise ValueError("project, resource, and non-negative capacity are required")
        with self._lock, self._connection:
            active = self._connection.execute(
                """
                SELECT COALESCE(SUM(amount), 0) AS used
                FROM scheduler_resource_reservations
                WHERE project_id = %s AND resource = %s AND released_at IS NULL
                """,
                (project_id, resource),
            ).fetchone()["used"]
            if capacity < active:
                raise ValueError("resource capacity cannot be lower than active reservations")
            self._connection.execute(
                """
                INSERT INTO scheduler_resources (project_id, resource, capacity) VALUES (%s, %s, %s)
                ON CONFLICT(project_id, resource) DO UPDATE SET capacity = excluded.capacity
                """,
                (project_id, resource, capacity),
            )

    def record_signal(self, project_id: str, signal: str) -> None:
        if not project_id.strip() or not signal.strip():
            raise ValueError("project_id and signal are required")
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO scheduler_signals (project_id, signal, produced_at)
                VALUES (%s, %s, %s)
                ON CONFLICT(project_id, signal) DO UPDATE SET produced_at = excluded.produced_at
                """,
                (project_id, signal, datetime.now(timezone.utc).isoformat()),
            )

    def resource_capacity(self, project_id: str, resource: str) -> Tuple[int, int]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT resources.capacity,
                       resources.capacity - COALESCE(SUM(
                           CASE WHEN reservations.released_at IS NULL
                                THEN reservations.amount ELSE 0 END
                       ), 0) AS available
                FROM scheduler_resources AS resources
                LEFT JOIN scheduler_resource_reservations AS reservations
                  ON reservations.project_id = resources.project_id
                 AND reservations.resource = resources.resource
                WHERE resources.project_id = %s AND resources.resource = %s
                GROUP BY resources.capacity
                """,
                (project_id, resource),
            ).fetchone()
        if row is None:
            raise KeyError("unknown resource: {}/{}".format(project_id, resource))
        return row["capacity"], row["available"]

    def list_resource_capacities(self, project_id: str) -> List[Tuple[str, int, int]]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT resources.resource, resources.capacity,
                       resources.capacity - COALESCE(SUM(
                           CASE WHEN reservations.released_at IS NULL
                                THEN reservations.amount ELSE 0 END
                       ), 0) AS available
                FROM scheduler_resources AS resources
                LEFT JOIN scheduler_resource_reservations AS reservations
                  ON reservations.project_id = resources.project_id
                 AND reservations.resource = resources.resource
                WHERE resources.project_id = %s
                GROUP BY resources.resource, resources.capacity
                ORDER BY resources.resource
                """,
                (project_id,),
            ).fetchall()
        return [(row["resource"], row["capacity"], row["available"]) for row in rows]

    def claim_resource(
        self,
        resource: str,
        amount: int,
        reservation_id: str,
        project_id: str,
        job_id: str,
    ) -> bool:
        if amount < 1:
            raise ValueError("resource reservation amount must be positive")
        with self._lock:
            self._connection.begin_serialized()
            try:
                existing = self._connection.execute(
                    """
                    SELECT resource, amount, project_id, job_id, released_at
                    FROM scheduler_resource_reservations WHERE reservation_id = %s
                    """,
                    (reservation_id,),
                ).fetchone()
                if existing is not None:
                    if existing["released_at"] is not None:
                        self._connection.execute(
                            "DELETE FROM scheduler_resource_reservations WHERE reservation_id = %s",
                            (reservation_id,),
                        )
                        existing = None
                if existing is not None:
                    matches = (
                        existing["resource"] == resource
                        and existing["amount"] == amount
                        and existing["project_id"] == project_id
                        and existing["job_id"] == job_id
                    )
                    self._connection.commit()
                    if not matches:
                        raise ValueError("resource reservation ID conflict")
                    return True
                row = self._connection.execute(
                    """
                    SELECT resources.capacity - COALESCE(SUM(
                        CASE WHEN reservations.released_at IS NULL
                             THEN reservations.amount ELSE 0 END
                    ), 0) AS available
                    FROM scheduler_resources AS resources
                    LEFT JOIN scheduler_resource_reservations AS reservations
                      ON reservations.resource = resources.resource
                     AND reservations.project_id = resources.project_id
                    WHERE resources.project_id = %s AND resources.resource = %s
                    GROUP BY resources.capacity
                    """,
                    (project_id, resource),
                ).fetchone()
                if row is None or row["available"] < amount:
                    self._connection.rollback()
                    return False
                self._connection.execute(
                    """
                    INSERT INTO scheduler_resource_reservations (
                        reservation_id, resource, project_id, job_id, amount, claimed_at
                    ) VALUES (%s, %s, %s, %s, %s, %s)
                    """,
                    (
                        reservation_id,
                        resource,
                        project_id,
                        job_id,
                        amount,
                        datetime.now(timezone.utc).isoformat(),
                    ),
                )
                self._connection.commit()
                return True
            except Exception:
                self._connection.rollback()
                raise

    def confirm_resource(self, reservation_id: str, message_id: str) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE scheduler_resource_reservations SET message_id = %s
                WHERE reservation_id = %s AND released_at IS NULL
                  AND (message_id IS NULL OR message_id = %s)
                """,
                (message_id, reservation_id, message_id),
            )
            if cursor.rowcount != 1:
                raise ValueError("resource reservation is not active")

    def release_resource(self, reservation_id: str) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                UPDATE scheduler_resource_reservations SET released_at = %s
                WHERE reservation_id = %s AND released_at IS NULL
                """,
                (datetime.now(timezone.utc).isoformat(), reservation_id),
            )

    def purge_released_reservations(self, before: datetime, limit: int = 1000) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM scheduler_resource_reservations
                WHERE ctid = ANY (ARRAY(
                    SELECT ctid FROM scheduler_resource_reservations
                    WHERE released_at IS NOT NULL AND released_at < %s
                    ORDER BY released_at ASC, reservation_id ASC
                    LIMIT %s
                    FOR UPDATE SKIP LOCKED
                ))
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            )
            return cursor.rowcount

    def consume_event(
        self,
        project_id: str,
        event_key: str,
        units: Optional[Sequence[str]] = None,
        visible_since: Optional[datetime] = None,
    ) -> None:
        """Consume the oldest active occurrence of an event.

        A scheduler that holds only some scheduling units names them, with
        the moment before which a consumption by another unit no longer
        counts (``visible_since``; see unit_events). The occurrence is then
        consumed for exactly those units: the first consumption sets
        consumed_at as before, and a unit another replica holds can still
        fire on it until its own replica has evaluated it.
        """
        if units is not None:
            self._consume_for_units(project_id, event_key, units, visible_since)
            return
        with self._lock, self._connection:
            self._connection.execute(
                """
                UPDATE scheduler_events SET consumed_at = %s
                WHERE project_id = %s AND occurrence_id = (
                    SELECT occurrence_id FROM scheduler_events
                    WHERE project_id = %s AND event_key = %s AND consumed_at IS NULL
                    ORDER BY created_at, occurrence_id LIMIT 1
                )
                """,
                (
                    datetime.now(timezone.utc).isoformat(),
                    project_id,
                    project_id,
                    event_key,
                ),
            )

    def _consume_for_units(
        self,
        project_id: str,
        event_key: str,
        units: Sequence[str],
        visible_since: Optional[datetime],
    ) -> None:
        if visible_since is None or visible_since.tzinfo is None:
            raise ValueError("visible_since must be timezone-aware when units are named")
        now = datetime.now(timezone.utc).isoformat()
        # One statement: the occurrence chosen is the oldest one still
        # active for at least one of these units, and it is marked consumed
        # for all of them, as one pass over all of them would have done.
        with self._lock, self._connection:
            self._connection.execute(
                """
                WITH target AS (
                    SELECT e.occurrence_id FROM scheduler_events e
                    WHERE e.project_id = %s AND e.event_key = %s
                      AND (
                          e.consumed_at IS NULL
                          OR (
                              e.consumed_at > %s
                              AND EXISTS (
                                  SELECT 1 FROM scheduler_event_consumptions c
                                  WHERE c.project_id = e.project_id
                                    AND c.occurrence_id = e.occurrence_id
                              )
                              AND EXISTS (
                                  SELECT 1 FROM unnest(%s::text[]) AS u(unit_id)
                                  WHERE NOT EXISTS (
                                      SELECT 1 FROM scheduler_event_consumptions c
                                      WHERE c.project_id = e.project_id
                                        AND c.occurrence_id = e.occurrence_id
                                        AND c.unit_id = u.unit_id
                                  )
                              )
                          )
                      )
                    ORDER BY e.created_at, e.occurrence_id LIMIT 1
                ), marked AS (
                    UPDATE scheduler_events SET consumed_at = COALESCE(consumed_at, %s)
                    WHERE project_id = %s
                      AND occurrence_id IN (SELECT occurrence_id FROM target)
                )
                INSERT INTO scheduler_event_consumptions (
                    project_id, occurrence_id, unit_id, consumed_at
                )
                SELECT %s, target.occurrence_id, u.unit_id, %s
                FROM target CROSS JOIN unnest(%s::text[]) AS u(unit_id)
                ON CONFLICT DO NOTHING
                """,
                (
                    project_id,
                    event_key,
                    visible_since.astimezone(timezone.utc).isoformat(),
                    list(units),
                    now,
                    project_id,
                    project_id,
                    now,
                    list(units),
                ),
            )

    def unit_events(
        self, units: Sequence[str], visible_since: datetime
    ) -> Dict[str, FrozenSet[Tuple[str, str]]]:
        """Events another unit has consumed that these units have not.

        current_state() lists only occurrences nobody has consumed. When the
        scheduling units are split across replicas, one replica consuming an
        occurrence would hide it from units the others hold before they had
        evaluated it, so for each named unit this adds back the occurrences
        some other unit consumed after ``visible_since`` and it has not.
        The bound is what keeps an occurrence from staying live for a unit
        forever: a replica evaluates the units it holds well inside it, and
        one that has died loses them to another inside it too. Occurrences
        consumed before units existed have no consumption rows, and stay
        consumed.
        """
        if visible_since.tzinfo is None:
            raise ValueError("visible_since must be timezone-aware")
        if not units:
            return {}
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT u.unit_id, e.project_id, e.event_key
                FROM scheduler_events e CROSS JOIN unnest(%s::text[]) AS u(unit_id)
                WHERE e.consumed_at IS NOT NULL AND e.consumed_at > %s
                  AND EXISTS (
                      SELECT 1 FROM scheduler_event_consumptions c
                      WHERE c.project_id = e.project_id AND c.occurrence_id = e.occurrence_id
                  )
                  AND NOT EXISTS (
                      SELECT 1 FROM scheduler_event_consumptions c
                      WHERE c.project_id = e.project_id AND c.occurrence_id = e.occurrence_id
                        AND c.unit_id = u.unit_id
                  )
                """,
                (list(units), visible_since.astimezone(timezone.utc).isoformat()),
            ).fetchall()
        events: Dict[str, set] = {}
        for row in rows:
            events.setdefault(row[0], set()).add((row[1], row[2]))
        return {unit: frozenset(keys) for unit, keys in events.items()}

    def purge_consumed_events(self, before: datetime, limit: int = 1000) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            row = self._connection.execute(
                """
                WITH purged AS (
                    DELETE FROM scheduler_events
                    WHERE ctid = ANY (ARRAY(
                        SELECT ctid FROM scheduler_events
                        WHERE consumed_at IS NOT NULL AND consumed_at < %s
                        ORDER BY consumed_at ASC, occurrence_id ASC
                        LIMIT %s
                        FOR UPDATE SKIP LOCKED
                    ))
                    RETURNING project_id, occurrence_id
                ), consumptions AS (
                    DELETE FROM scheduler_event_consumptions c
                    USING purged
                    WHERE c.project_id = purged.project_id
                      AND c.occurrence_id = purged.occurrence_id
                )
                SELECT count(*) FROM purged
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            ).fetchone()
            return int(row[0])

    def close(self) -> None:
        with self._lock:
            self._connection.close()


def _outputs_of(row) -> Dict[str, str]:
    """The outputs a job's latest outcome carried, or nothing for a row
    written before outcomes kept them."""
    try:
        raw = row["outputs_json"]
    except (KeyError, IndexError):
        return {}
    if not raw:
        return {}
    try:
        loaded = json.loads(raw)
    except ValueError:
        return {}
    return {str(k): str(v) for k, v in loaded.items()} if isinstance(loaded, dict) else {}
