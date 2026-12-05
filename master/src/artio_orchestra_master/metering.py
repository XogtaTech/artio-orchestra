import csv
import io
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from threading import RLock
from typing import List, Optional

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


METER_NAME = "ORCHESTRATED_WORKLOADS"


class WorkloadAllowanceExceeded(RuntimeError):
    pass


@dataclass(frozen=True)
class WorkloadUsage:
    project_id: str
    period: str
    workloads: int
    allowance: Optional[int]


class PostgresWorkloadMeter:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "workload-meter")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def set_allowance(self, project_id: str, monthly_allowance: int) -> None:
        if not project_id.strip():
            raise ValueError("project_id is required")
        if monthly_allowance < 0:
            raise ValueError("monthly allowance cannot be negative")
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO workload_allowances (project_id, monthly_allowance)
                VALUES (%s, %s)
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
            self._connection.begin_serialized()
            try:
                existing = self._connection.execute(
                    """
                    SELECT 1 FROM metered_workloads
                    WHERE project_id = %s AND dispatch_id = %s
                    """,
                    (project_id, dispatch_id),
                ).fetchone()
                if existing is not None:
                    self._connection.commit()
                    return False
                allowance_row = self._connection.execute(
                    """
                    SELECT monthly_allowance FROM workload_allowances
                    WHERE project_id = %s
                    """,
                    (project_id,),
                ).fetchone()
                used = self._connection.execute(
                    """
                    SELECT COUNT(*) FROM metered_workloads
                    WHERE project_id = %s AND period = %s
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
                    ) VALUES (%s, %s, %s, %s)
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
                WHERE project_id = %s AND period = %s
                """,
                (project_id, period),
            ).fetchone()[0]
            row = self._connection.execute(
                """
                SELECT monthly_allowance FROM workload_allowances
                WHERE project_id = %s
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
                SELECT project_id FROM metered_workloads WHERE period = %s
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
