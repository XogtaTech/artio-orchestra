import csv
import io
import json
import sqlite3
from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import RLock
from typing import Callable, List, Optional, Sequence, Tuple, Union


RUN_REPORT_COLUMNS = (
    "project_id",
    "job_id",
    "run_id",
    "correlation_id",
    "status",
    "started_at",
    "ended_at",
    "duration_ms",
    "exit_code",
    "error",
)


@dataclass(frozen=True)
class ReportDefinition:
    report_id: str
    project_id: str
    name: str
    columns: Tuple[str, ...]
    output_format: str = "JSON"
    job_id: Optional[str] = None
    status: Optional[str] = None
    delivery_interval_minutes: Optional[int] = None
    destination: Optional[str] = None
    last_delivered_at: Optional[datetime] = None

    def __post_init__(self) -> None:
        for field_name in ("report_id", "project_id", "name"):
            if not getattr(self, field_name).strip():
                raise ValueError("{} is required".format(field_name))
        if not self.columns:
            raise ValueError("at least one report column is required")
        unknown = set(self.columns) - set(RUN_REPORT_COLUMNS)
        if unknown:
            raise ValueError("unknown report column(s): {}".format(", ".join(sorted(unknown))))
        if self.output_format not in {"CSV", "JSON"}:
            raise ValueError("output_format must be CSV or JSON")
        if self.delivery_interval_minutes is not None:
            if self.delivery_interval_minutes < 1:
                raise ValueError("delivery interval must be positive")
            if not (self.destination or "").strip():
                raise ValueError("scheduled reports require a destination")
        if self.last_delivered_at and self.last_delivered_at.tzinfo is None:
            raise ValueError("last_delivered_at must be timezone-aware")


class SQLiteReportStore:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS report_definitions (
                    project_id TEXT NOT NULL,
                    report_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    columns_json TEXT NOT NULL,
                    output_format TEXT NOT NULL,
                    job_id TEXT,
                    status TEXT,
                    delivery_interval_minutes INTEGER,
                    destination TEXT,
                    last_delivered_at TEXT,
                    PRIMARY KEY (project_id, report_id)
                )
                """
            )

    def put(self, report: ReportDefinition) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO report_definitions (
                    project_id, report_id, name, columns_json, output_format,
                    job_id, status, delivery_interval_minutes, destination,
                    last_delivered_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(project_id, report_id) DO UPDATE SET
                    name = excluded.name,
                    columns_json = excluded.columns_json,
                    output_format = excluded.output_format,
                    job_id = excluded.job_id,
                    status = excluded.status,
                    delivery_interval_minutes = excluded.delivery_interval_minutes,
                    destination = excluded.destination
                """,
                (
                    report.project_id,
                    report.report_id,
                    report.name,
                    json.dumps(report.columns),
                    report.output_format,
                    report.job_id,
                    report.status,
                    report.delivery_interval_minutes,
                    report.destination,
                    report.last_delivered_at.astimezone(timezone.utc).isoformat()
                    if report.last_delivered_at else None,
                ),
            )

    def get(self, project_id: str, report_id: str) -> ReportDefinition:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM report_definitions WHERE project_id = ? AND report_id = ?",
                (project_id, report_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown report: {}/{}".format(project_id, report_id))
        return self._from_row(row)

    def list_for_project(self, project_id: str) -> List[ReportDefinition]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT * FROM report_definitions WHERE project_id = ? ORDER BY report_id",
                (project_id,),
            ).fetchall()
        return [self._from_row(row) for row in rows]

    def due(self, at: datetime) -> List[ReportDefinition]:
        if at.tzinfo is None:
            raise ValueError("delivery time must be timezone-aware")
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT * FROM report_definitions
                WHERE delivery_interval_minutes IS NOT NULL
                ORDER BY project_id, report_id
                """
            ).fetchall()
        reports = [self._from_row(row) for row in rows]
        return [
            report for report in reports
            if report.last_delivered_at is None
            or report.last_delivered_at + timedelta(
                minutes=report.delivery_interval_minutes or 0
            ) <= at
        ]

    def mark_delivered(self, report: ReportDefinition, at: datetime) -> None:
        if at.tzinfo is None:
            raise ValueError("delivery time must be timezone-aware")
        with self._lock, self._connection:
            self._connection.execute(
                """
                UPDATE report_definitions SET last_delivered_at = ?
                WHERE project_id = ? AND report_id = ?
                """,
                (at.astimezone(timezone.utc).isoformat(), report.project_id, report.report_id),
            )

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    @staticmethod
    def _from_row(row) -> ReportDefinition:
        return ReportDefinition(
            report_id=row["report_id"],
            project_id=row["project_id"],
            name=row["name"],
            columns=tuple(json.loads(row["columns_json"])),
            output_format=row["output_format"],
            job_id=row["job_id"],
            status=row["status"],
            delivery_interval_minutes=row["delivery_interval_minutes"],
            destination=row["destination"],
            last_delivered_at=datetime.fromisoformat(row["last_delivered_at"])
            if row["last_delivered_at"] else None,
        )


def render_report(report: ReportDefinition, runs: Sequence[object]) -> str:
    rows = []
    for run in runs:
        values = asdict(run)
        status = values.get("status")
        if hasattr(status, "value"):
            values["status"] = status.value
        for key, value in tuple(values.items()):
            if isinstance(value, datetime):
                values[key] = value.astimezone(timezone.utc).isoformat()
        if report.job_id and values.get("job_id") != report.job_id:
            continue
        if report.status and values.get("status") != report.status:
            continue
        rows.append({column: values.get(column) for column in report.columns})
    if report.output_format == "JSON":
        return json.dumps(rows, sort_keys=True, separators=(",", ":"))
    output = io.StringIO(newline="")
    writer = csv.DictWriter(output, fieldnames=report.columns)
    writer.writeheader()
    writer.writerows(rows)
    return output.getvalue()


class ReportDeliveryService:
    def __init__(self, reports: SQLiteReportStore, runs, sender: Callable) -> None:
        self._reports = reports
        self._runs = runs
        self._sender = sender

    def deliver_due(self, at: datetime, limit: int = 1000) -> int:
        delivered = 0
        for report in self._reports.due(at):
            payload = render_report(
                report,
                self._runs.list_runs(report.project_id, limit, job_id=report.job_id),
            )
            self._sender(report.destination, report.output_format, payload)
            self._reports.mark_delivered(report, at)
            delivered += 1
        return delivered
