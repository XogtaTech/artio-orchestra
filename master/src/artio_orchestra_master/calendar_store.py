import json
import sqlite3
from datetime import date
from pathlib import Path
from threading import RLock
from typing import List, Union

from artio_orchestra_calendar import BusinessCalendar
from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns


class SQLiteCalendarStore:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS business_calendars (
                    calendar_id TEXT PRIMARY KEY,
                    project_id TEXT NOT NULL,
                    time_zone TEXT NOT NULL,
                    working_weekdays_json TEXT NOT NULL,
                    holidays_json TEXT NOT NULL,
                    additional_business_days_json TEXT NOT NULL,
                    version INTEGER NOT NULL CHECK (version >= 1)
                )
                """
            )
        migrate_sqlite(
            self._connection,
            "calendars",
            (SQLiteMigration(1, require_columns({
                "business_calendars": (
                    "calendar_id", "project_id", "time_zone", "working_weekdays_json",
                    "holidays_json", "additional_business_days_json", "version",
                ),
            })),),
        )
        with self._connection:
            self._connection.execute(
                """
                CREATE INDEX IF NOT EXISTS idx_business_calendars_project
                ON business_calendars (project_id, calendar_id)
                """
            )

    def create(self, project_id: str, calendar: BusinessCalendar) -> BusinessCalendar:
        if not project_id.strip():
            raise ValueError("project_id is required")
        try:
            with self._lock, self._connection:
                self._connection.execute(
                    """
                    INSERT INTO business_calendars (
                        calendar_id, project_id, time_zone, working_weekdays_json,
                        holidays_json, additional_business_days_json, version
                    ) VALUES (?, ?, ?, ?, ?, ?, 1)
                    """,
                    self._values(project_id, calendar),
                )
        except sqlite3.IntegrityError as error:
            raise ValueError("calendar {} already exists".format(calendar.calendar_id)) from error
        return BusinessCalendar(
            calendar_id=calendar.calendar_id,
            time_zone=calendar.time_zone,
            working_weekdays=calendar.working_weekdays,
            holidays=calendar.holidays,
            additional_business_days=calendar.additional_business_days,
            version=1,
        )

    def get(self, project_id: str, calendar_id: str) -> BusinessCalendar:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM business_calendars WHERE project_id = ? AND calendar_id = ?",
                (project_id, calendar_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown business calendar: {}".format(calendar_id))
        return self._decode(row)

    def list_for_project(self, project_id: str) -> List[BusinessCalendar]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT * FROM business_calendars WHERE project_id = ? ORDER BY calendar_id",
                (project_id,),
            ).fetchall()
        return [self._decode(row) for row in rows]

    def list_all(self) -> List[BusinessCalendar]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT * FROM business_calendars ORDER BY calendar_id"
            ).fetchall()
        return [self._decode(row) for row in rows]

    def update(
        self,
        project_id: str,
        calendar: BusinessCalendar,
        expected_version: int,
    ) -> BusinessCalendar:
        values = self._values(project_id, calendar)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE business_calendars SET
                    time_zone = ?, working_weekdays_json = ?, holidays_json = ?,
                    additional_business_days_json = ?, version = version + 1
                WHERE calendar_id = ? AND project_id = ? AND version = ?
                """,
                (values[2], values[3], values[4], values[5], calendar.calendar_id,
                 project_id, expected_version),
            )
        if cursor.rowcount != 1:
            try:
                self.get(project_id, calendar.calendar_id)
            except KeyError:
                raise
            raise ValueError("calendar version conflict")
        return self.get(project_id, calendar.calendar_id)

    def close(self) -> None:
        self._connection.close()

    @staticmethod
    def _values(project_id: str, calendar: BusinessCalendar):
        return (
            calendar.calendar_id,
            project_id,
            calendar.time_zone,
            json.dumps(sorted(calendar.working_weekdays)),
            json.dumps([value.isoformat() for value in sorted(calendar.holidays)]),
            json.dumps([value.isoformat() for value in sorted(calendar.additional_business_days)]),
        )

    @staticmethod
    def _decode(row: sqlite3.Row) -> BusinessCalendar:
        return BusinessCalendar(
            calendar_id=row["calendar_id"],
            time_zone=row["time_zone"],
            working_weekdays=frozenset(json.loads(row["working_weekdays_json"])),
            holidays=frozenset(date.fromisoformat(value) for value in json.loads(row["holidays_json"])),
            additional_business_days=frozenset(
                date.fromisoformat(value)
                for value in json.loads(row["additional_business_days_json"])
            ),
            version=row["version"],
        )