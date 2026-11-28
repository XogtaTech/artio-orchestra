import csv
import io
import json
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from threading import RLock
from typing import List, Optional, Union


METER_NAME = "ORCHESTRATED_WORKLOADS"


class WorkloadAllowanceExceeded(RuntimeError):
    pass


@dataclass(frozen=True)
class WorkloadUsage:
    project_id: str
    period: str
    workloads: int
    allowance: Optional[int]


class SQLiteWorkloadMeter:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._lock = RLock()
        with self._connection:
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS workload_allowances (
                    project_id TEXT PRIMARY KEY,
                    monthly_allowance INTEGER NOT NULL CHECK (monthly_allowance >= 0)
                );
                CREATE TABLE IF NOT EXISTS metered_workloads (
                    project_id TEXT NOT NULL,
                    dispatch_id TEXT NOT NULL,
                    period TEXT NOT NULL,
                    dispatched_at TEXT NOT NULL,
                    PRIMARY KEY (project_id, dispatch_id)
                );
                CREATE INDEX IF NOT EXISTS idx_metered_workloads_period
                    ON metered_workloads(project_id, period);
                """
            )

    def set_allowance(self, project_id: str, monthly_allowance: int) -> None:
        if not project_id.strip():
            raise ValueError("project_id is required")
        if monthly_allowance < 0:
            raise ValueError("monthly allowance cannot be negative")
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO workload_allowances (project_id, monthly_allowance)
                VALUES (?, ?)
                ON CONFLICT(project_id) DO UPDATE SET
                    monthly_allowance = excluded.monthly_allowance
                """,
                (project_id, monthly_allowance),
            )

    def reserve(self, project_id: str, dispatch_id: str, at: datetime) -> bool:
        if at.tzinfo is None:
            raise ValueError("dispatch timestamp must be timezone-aware")
        if not project_id.strip() or not dispatch_id.strip():
            raise ValueError("project_id and dispatch_id are required")
        period = at.astimezone(timezone.utc).strftime("%Y-%m")
        with self._lock:
            self._connection.execute("BEGIN IMMEDIATE")
            try:
                existing = self._connection.execute(
                    """
                    SELECT 1 FROM metered_workloads
                    WHERE project_id = ? AND dispatch_id = ?
                    """,
                    (project_id, dispatch_id),
                ).fetchone()
                if existing is not None:
                    self._connection.commit()
                    return False
                allowance_row = self._connection.execute(
                    """
                    SELECT monthly_allowance FROM workload_allowances
                    WHERE project_id = ?
                    """,
                    (project_id,),
                ).fetchone()
                used = self._connection.execute(
                    """
                    SELECT COUNT(*) FROM metered_workloads
                    WHERE project_id = ? AND period = ?
                    """,
                    (project_id, period),
                ).fetchone()[0]
                allowance = allowance_row[0] if allowance_row is not None else None
                if allowance is not None and used >= allowance:
                    raise WorkloadAllowanceExceeded(
                        "{} exhausted {} workload allowance for {}".format(
                            project_id, allowance, period
                        )
                    )
                self._connection.execute(
                    """
                    INSERT INTO metered_workloads (
                        project_id, dispatch_id, period, dispatched_at
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (
                        project_id,
                        dispatch_id,
                        period,
                        at.astimezone(timezone.utc).isoformat(),
                    ),
                )
                self._connection.commit()
                return True
            except Exception:
                self._connection.rollback()
                raise

    def usage(self, project_id: str, period: str) -> WorkloadUsage:
        with self._lock:
            workloads = self._connection.execute(
                """
                SELECT COUNT(*) FROM metered_workloads
                WHERE project_id = ? AND period = ?
                """,
                (project_id, period),
            ).fetchone()[0]
            row = self._connection.execute(
                """
                SELECT monthly_allowance FROM workload_allowances
                WHERE project_id = ?
                """,
                (project_id,),
            ).fetchone()
        return WorkloadUsage(
            project_id=project_id,
            period=period,
            workloads=workloads,
            allowance=row[0] if row is not None else None,
        )

    def list_usage(self, period: str) -> List[WorkloadUsage]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT project_id FROM workload_allowances
                UNION
                SELECT project_id FROM metered_workloads WHERE period = ?
                ORDER BY project_id
                """,
                (period,),
            ).fetchall()
        return [self.usage(row[0], period) for row in rows]

    def export(self, period: str, output_format: str = "JSON") -> str:
        rows = [
            {
                "meter": METER_NAME,
                "project_id": item.project_id,
                "period": item.period,
                "workloads": item.workloads,
                "allowance": item.allowance,
            }
            for item in self.list_usage(period)
        ]
        if output_format == "JSON":
            return json.dumps(rows, sort_keys=True, separators=(",", ":"))
        if output_format != "CSV":
            raise ValueError("output_format must be CSV or JSON")
        output = io.StringIO(newline="")
        writer = csv.DictWriter(
            output,
            fieldnames=("meter", "project_id", "period", "workloads", "allowance"),
        )
        writer.writeheader()
        writer.writerows(rows)
        return output.getvalue()

    def close(self) -> None:
        self._connection.close()
