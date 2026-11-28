import json
import sqlite3
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import Dict, List, Optional, Tuple, Union
from uuid import uuid4

from artio_orchestra_core import Outcome, OutcomeStatus
from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns
from artio_orchestra_master.scheduler import SchedulerState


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


class SQLiteSchedulerStateStore:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS scheduler_events (
                    project_id TEXT NOT NULL,
                    event_key TEXT NOT NULL,
                    occurrence_id TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    consumed_at TEXT,
                    PRIMARY KEY (project_id, occurrence_id)
                )
                """
            )
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS scheduler_outcome_messages (
                    message_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    observed_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS scheduler_inflight (
                    message_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    dispatched_at TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS scheduler_job_outcomes (
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    observed_at TEXT NOT NULL,
                    exit_code INTEGER,
                    outputs_json TEXT NOT NULL DEFAULT '{}',
                    PRIMARY KEY (project_id, job_id)
                );
                CREATE TABLE IF NOT EXISTS scheduler_signals (
                    project_id TEXT NOT NULL,
                    signal TEXT NOT NULL,
                    produced_at TEXT NOT NULL,
                    PRIMARY KEY (project_id, signal)
                );
                CREATE TABLE IF NOT EXISTS scheduler_resources (
                    project_id TEXT NOT NULL,
                    resource TEXT NOT NULL,
                    capacity INTEGER NOT NULL CHECK (capacity >= 0),
                    PRIMARY KEY (project_id, resource)
                );
                CREATE TABLE IF NOT EXISTS scheduler_resource_reservations (
                    reservation_id TEXT PRIMARY KEY,
                    resource TEXT NOT NULL,
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    amount INTEGER NOT NULL CHECK (amount > 0),
                    message_id TEXT UNIQUE,
                    claimed_at TEXT NOT NULL,
                    released_at TEXT
                );
                CREATE TABLE IF NOT EXISTS scheduler_runs (
                    project_id TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    correlation_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    started_at TEXT,
                    ended_at TEXT,
                    duration_ms INTEGER,
                    exit_code INTEGER,
                    error TEXT,
                    metrics_json TEXT NOT NULL,
                    outputs_json TEXT NOT NULL,
                    artifact_refs_json TEXT NOT NULL,
                    produced_datasets_json TEXT NOT NULL,
                    downstream_signals_json TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (project_id, run_id)
                );
                CREATE TABLE IF NOT EXISTS scheduler_run_attempts (
                    project_id TEXT NOT NULL,
                    schedule_instance_id TEXT NOT NULL,
                    attempt_id TEXT NOT NULL,
                    attempt_number INTEGER NOT NULL CHECK (attempt_number >= 0),
                    parent_attempt_id TEXT,
                    status TEXT NOT NULL,
                    started_at TEXT,
                    ended_at TEXT,
                    duration_ms INTEGER,
                    exit_code INTEGER,
                    error TEXT,
                    updated_at TEXT NOT NULL,
                    PRIMARY KEY (project_id, attempt_id),
                    UNIQUE (project_id, schedule_instance_id, attempt_number)
                );
                CREATE INDEX IF NOT EXISTS idx_scheduler_runs_project_updated
                ON scheduler_runs (project_id, updated_at DESC);
                CREATE INDEX IF NOT EXISTS idx_scheduler_runs_job_updated
                ON scheduler_runs (project_id, job_id, updated_at DESC);
                CREATE INDEX IF NOT EXISTS idx_scheduler_runs_ended_at
                ON scheduler_runs (ended_at)
                WHERE ended_at IS NOT NULL;
                """
            )
            self._connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_scheduler_events_active
                ON scheduler_events (project_id, event_key, consumed_at)
                """
            )
            self._connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_scheduler_events_consumed_at
                ON scheduler_events (consumed_at)
                WHERE consumed_at IS NOT NULL
                """
            )
            self._connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_scheduler_reservations_released_at
                ON scheduler_resource_reservations (released_at)
                WHERE released_at IS NOT NULL
                """
            )
        migrate_sqlite(
            self._connection,
            "scheduler-state",
            (
                SQLiteMigration(1, require_columns({
                    "scheduler_events": ("project_id", "event_key", "occurrence_id", "consumed_at"),
                    "scheduler_outcome_messages": ("message_id", "project_id", "job_id"),
                    "scheduler_job_outcomes": ("project_id", "job_id", "status", "exit_code"),
                    "scheduler_signals": ("project_id", "signal", "produced_at"),
                    "scheduler_resources": ("project_id", "resource", "capacity"),
                    "scheduler_resource_reservations": (
                        "reservation_id", "project_id", "resource", "amount", "released_at"
                    ),
                    "scheduler_runs": ("project_id", "run_id", "job_id", "status", "updated_at"),
                })),
                SQLiteMigration(2, require_columns({
                    "scheduler_run_attempts": (
                        "project_id", "schedule_instance_id", "attempt_id",
                        "attempt_number", "parent_attempt_id", "status", "updated_at",
                    ),
                })),
            ),
        )
        self._ensure_outputs_column()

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
                INSERT OR IGNORE INTO scheduler_events (
                    project_id, event_key, occurrence_id, created_at
                ) VALUES (?, ?, ?, ?)
                """,
                (project_id, event_key, occurrence, created_at.isoformat()),
            )
            if cursor.rowcount == 0:
                existing = self._connection.execute(
                    """
                    SELECT event_key FROM scheduler_events
                    WHERE project_id = ? AND occurrence_id = ?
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

    def _ensure_outputs_column(self) -> None:
        """A SQLite file created before outcomes kept their outputs gains the
        column here. PostgreSQL gets it from its migration; PRAGMA is not
        its language, and a failed statement there poisons the transaction."""
        if not type(self._connection).__module__.startswith("sqlite3"):
            return
        columns = {row[1] for row in self._connection.execute("PRAGMA table_info(scheduler_job_outcomes)")}
        if "outputs_json" not in columns:
            with self._lock, self._connection:
                self._connection.execute(
                    "ALTER TABLE scheduler_job_outcomes ADD COLUMN outputs_json TEXT NOT NULL DEFAULT '{}'"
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
                VALUES (?, ?, ?, ?)
                ON CONFLICT(message_id) DO NOTHING
                """,
                (message_id, project_id, job_id, normalized),
            )

    def list_active_events(self, project_id: str) -> List[Tuple[str, str, datetime]]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT event_key, occurrence_id, created_at
                FROM scheduler_events
                WHERE project_id = ? AND consumed_at IS NULL
                ORDER BY created_at DESC, occurrence_id
                """,
                (project_id,),
            ).fetchall()
        return [
            (row["event_key"], row["occurrence_id"], datetime.fromisoformat(row["created_at"]))
            for row in rows
        ]

    def record_outcome(self, outcome: Outcome) -> bool:
        project_id = outcome.envelope.project_id
        observed_at = (outcome.ended_at or outcome.started_at or outcome.envelope.timestamp)
        normalized = observed_at.astimezone(timezone.utc).isoformat()
        with self._lock, self._connection:
            inserted = self._connection.execute(
                """
                INSERT OR IGNORE INTO scheduler_outcome_messages (
                    message_id, project_id, job_id, observed_at
                ) VALUES (?, ?, ?, ?)
                """,
                (outcome.envelope.message_id, project_id, outcome.job_id, normalized),
            )
            if inserted.rowcount == 0:
                return False
            if outcome.status is not OutcomeStatus.RUNNING:
                self._connection.execute(
                    "DELETE FROM scheduler_inflight WHERE message_id = ?",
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
                ) VALUES (?, ?, ?, ?, ?, ?)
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
            self._connection.executemany(
                """
                INSERT INTO scheduler_signals (project_id, signal, produced_at)
                VALUES (?, ?, ?)
                ON CONFLICT(project_id, signal) DO UPDATE SET produced_at = excluded.produced_at
                """,
                (
                    (project_id, signal, normalized)
                    for signal in outcome.downstream_signals
                ),
            )
            self._connection.execute(
                """
                INSERT INTO scheduler_run_attempts (
                    project_id, schedule_instance_id, attempt_id, attempt_number,
                    parent_attempt_id, status, started_at, ended_at, duration_ms,
                    exit_code, error, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    produced_datasets_json, downstream_signals_json, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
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
                    updated_at = excluded.updated_at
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
                ),
            )
            if outcome.envelope.message_type.value == "OUTCOME_FINAL":
                self._connection.execute(
                    """
                    UPDATE scheduler_resource_reservations SET released_at = ?
                    WHERE message_id = ? AND released_at IS NULL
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
        query = "SELECT * FROM scheduler_runs WHERE project_id = ?"
        parameters: List[object] = [project_id]
        if job_id is not None:
            query += " AND job_id = ?"
            parameters.append(job_id)
        query += " ORDER BY updated_at DESC, run_id DESC LIMIT ?"
        parameters.append(limit)
        with self._lock:
            rows = self._connection.execute(query, parameters).fetchall()
        return [self._run_from_row(row) for row in rows]

    def get_run(self, project_id: str, run_id: str) -> RunRecord:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM scheduler_runs WHERE project_id = ? AND run_id = ?",
                (project_id, run_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown run: {}/{}".format(project_id, run_id))
        return self._run_from_row(row)

    def purge_runs(self, before: datetime, limit: int = 1000) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM scheduler_runs
                WHERE rowid IN (
                    SELECT rowid FROM scheduler_runs
                    WHERE ended_at IS NOT NULL AND ended_at < ?
                    ORDER BY ended_at ASC, run_id ASC
                    LIMIT ?
                )
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            )
            return cursor.rowcount
    def _run_from_row(self, row: sqlite3.Row) -> RunRecord:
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
        )

    def _attempts_for(self, project_id: str, schedule_instance_id: str) -> List[RunAttemptRecord]:
        rows = self._connection.execute(
            """
            SELECT * FROM scheduler_run_attempts
            WHERE project_id = ? AND schedule_instance_id = ?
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
                WHERE project_id = ? AND resource = ? AND released_at IS NULL
                """,
                (project_id, resource),
            ).fetchone()["used"]
            if capacity < active:
                raise ValueError("resource capacity cannot be lower than active reservations")
            self._connection.execute(
                """
                INSERT INTO scheduler_resources (project_id, resource, capacity) VALUES (?, ?, ?)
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
                VALUES (?, ?, ?)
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
                WHERE resources.project_id = ? AND resources.resource = ?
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
                WHERE resources.project_id = ?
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
            self._connection.execute("BEGIN IMMEDIATE")
            try:
                existing = self._connection.execute(
                    """
                    SELECT resource, amount, project_id, job_id, released_at
                    FROM scheduler_resource_reservations WHERE reservation_id = ?
                    """,
                    (reservation_id,),
                ).fetchone()
                if existing is not None:
                    if existing["released_at"] is not None:
                        self._connection.execute(
                            "DELETE FROM scheduler_resource_reservations WHERE reservation_id = ?",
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
                    WHERE resources.project_id = ? AND resources.resource = ?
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
                    ) VALUES (?, ?, ?, ?, ?, ?)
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
                if self._connection.in_transaction:
                    self._connection.rollback()
                raise

    def confirm_resource(self, reservation_id: str, message_id: str) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE scheduler_resource_reservations SET message_id = ?
                WHERE reservation_id = ? AND released_at IS NULL
                  AND (message_id IS NULL OR message_id = ?)
                """,
                (message_id, reservation_id, message_id),
            )
            if cursor.rowcount != 1:
                raise ValueError("resource reservation is not active")

    def release_resource(self, reservation_id: str) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                UPDATE scheduler_resource_reservations SET released_at = ?
                WHERE reservation_id = ? AND released_at IS NULL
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
                WHERE rowid IN (
                    SELECT rowid FROM scheduler_resource_reservations
                    WHERE released_at IS NOT NULL AND released_at < ?
                    ORDER BY released_at ASC, reservation_id ASC
                    LIMIT ?
                )
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            )
            return cursor.rowcount

    def consume_event(self, project_id: str, event_key: str) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                UPDATE scheduler_events SET consumed_at = ?
                WHERE project_id = ? AND occurrence_id = (
                    SELECT occurrence_id FROM scheduler_events
                    WHERE project_id = ? AND event_key = ? AND consumed_at IS NULL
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

    def purge_consumed_events(self, before: datetime, limit: int = 1000) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM scheduler_events
                WHERE rowid IN (
                    SELECT rowid FROM scheduler_events
                    WHERE consumed_at IS NOT NULL AND consumed_at < ?
                    ORDER BY consumed_at ASC, occurrence_id ASC
                    LIMIT ?
                )
                """,
                (before.astimezone(timezone.utc).isoformat(), limit),
            )
            return cursor.rowcount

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
