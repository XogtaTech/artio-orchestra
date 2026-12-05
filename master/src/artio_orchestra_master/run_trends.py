import sqlite3
from dataclasses import dataclass
from datetime import date, datetime, timezone
from pathlib import Path
from threading import RLock
from typing import List, Optional, Union

from artio_orchestra_core import MessageType, Outcome


@dataclass(frozen=True)
class DailyRunTrend:
    day: date
    project_id: str
    job_id: str
    status: str
    run_count: int
    average_duration_ms: Optional[float]


@dataclass(frozen=True)
class SlaObservation:
    ended_at: datetime
    duration_ms: int
    input_volume: float
    upstream_completion_ms: float


class SQLiteRunTrendStore:
    """Append-only terminal run facts stored outside purgeable run state."""

    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS run_trend_events (
                    project_id TEXT NOT NULL,
                    correlation_id TEXT NOT NULL,
                    run_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    status TEXT NOT NULL,
                    duration_ms INTEGER,
                    input_volume REAL,
                    upstream_completion_ms REAL,
                    ended_at TEXT NOT NULL,
                    recorded_at TEXT NOT NULL,
                    PRIMARY KEY (project_id, correlation_id)
                )
                """
            )
            columns = {
                row[1] for row in self._connection.execute("PRAGMA table_info(run_trend_events)")
            }
            if "input_volume" not in columns:
                self._connection.execute(
                    "ALTER TABLE run_trend_events ADD COLUMN input_volume REAL"
                )
            if "upstream_completion_ms" not in columns:
                self._connection.execute(
                    "ALTER TABLE run_trend_events ADD COLUMN upstream_completion_ms REAL"
                )

    def record_outcome(self, outcome: Outcome) -> bool:
        if outcome.envelope.message_type is not MessageType.OUTCOME_FINAL:
            return False
        ended_at = outcome.ended_at or outcome.envelope.timestamp
        normalized = ended_at.astimezone(timezone.utc).isoformat()
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT OR IGNORE INTO run_trend_events (
                    project_id, correlation_id, run_id, job_id, status,
                    duration_ms, input_volume, upstream_completion_ms,
                    ended_at, recorded_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    outcome.envelope.project_id,
                    outcome.envelope.correlation_id,
                    outcome.run_id,
                    outcome.job_id,
                    outcome.status.value,
                    outcome.duration_ms,
                    outcome.metrics.get("input_volume"),
                    outcome.metrics.get("upstream_completion_ms"),
                    normalized,
                    datetime.now(timezone.utc).isoformat(),
                ),
            )
        return cursor.rowcount == 1

    def sla_observations(self, project_id: str, job_id: str) -> List[SlaObservation]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT ended_at, duration_ms, input_volume, upstream_completion_ms
                FROM run_trend_events
                WHERE project_id = ? AND job_id = ? AND status = 'SUCCESS'
                  AND duration_ms IS NOT NULL AND input_volume IS NOT NULL
                  AND upstream_completion_ms IS NOT NULL
                ORDER BY ended_at
                """,
                (project_id, job_id),
            ).fetchall()
        return [
            SlaObservation(
                ended_at=datetime.fromisoformat(row["ended_at"]),
                duration_ms=row["duration_ms"],
                input_volume=row["input_volume"],
                upstream_completion_ms=row["upstream_completion_ms"],
            )
            for row in rows
        ]

    def daily(
        self,
        project_id: str,
        start: date,
        end: date,
        job_id: Optional[str] = None,
    ) -> List[DailyRunTrend]:
        if end < start:
            raise ValueError("trend end must not be before start")
        query = """
            SELECT substr(ended_at, 1, 10) AS day, project_id, job_id, status,
                   COUNT(*) AS run_count, AVG(duration_ms) AS average_duration_ms
            FROM run_trend_events
            WHERE project_id = ? AND substr(ended_at, 1, 10) BETWEEN ? AND ?
        """
        parameters = [project_id, start.isoformat(), end.isoformat()]
        if job_id is not None:
            query += " AND job_id = ?"
            parameters.append(job_id)
        query += " GROUP BY day, project_id, job_id, status ORDER BY day, job_id, status"
        with self._lock:
            rows = self._connection.execute(query, parameters).fetchall()
        return [
            DailyRunTrend(
                day=date.fromisoformat(row["day"]),
                project_id=row["project_id"],
                job_id=row["job_id"],
                status=row["status"],
                run_count=row["run_count"],
                # PostgreSQL averages an integer column to NUMERIC (a Decimal).
                average_duration_ms=(
                    float(row["average_duration_ms"])
                    if row["average_duration_ms"] is not None
                    else None
                ),
            )
            for row in rows
        ]

    def close(self) -> None:
        with self._lock:
            self._connection.close()