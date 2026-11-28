import json
import sqlite3
from dataclasses import asdict
from datetime import datetime, time
from pathlib import Path
from threading import RLock
from typing import List, Mapping, Optional, Union

from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    DependencyCondition,
    DependencyLogic,
    JobAction,
    JobDependency,
    MisfirePolicy,
)
from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns
from artio_orchestra_master.registry import EnvironmentRegistry
from artio_orchestra_master.scheduler import EventTrigger, ResourceRequirement, ScheduledJob, TimeTrigger


class SQLiteScheduleStore:
    def __init__(
        self,
        registry: EnvironmentRegistry,
        database: Union[str, Path] = ":memory:",
    ) -> None:
        self._registry = registry
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS schedules (
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    configuration_json TEXT NOT NULL,
                    version INTEGER NOT NULL CHECK (version >= 1),
                    PRIMARY KEY (project_id, job_id)
                )
                """
            )
        migrate_sqlite(
            self._connection,
            "schedules",
            (SQLiteMigration(1, require_columns({
                "schedules": ("project_id", "job_id", "configuration_json", "version"),
            })),),
        )

    def register(self, scheduled: ScheduledJob) -> None:
        self._validate_job(scheduled)
        with self._lock:
            try:
                with self._connection:
                    self._connection.execute(
                        """
                        INSERT INTO schedules (project_id, job_id, configuration_json, version)
                        VALUES (?, ?, ?, 1)
                        """,
                        (
                            scheduled.job.project_id,
                            scheduled.job.job_id,
                            self._encode(scheduled),
                        ),
                    )
            except sqlite3.IntegrityError as error:
                raise ValueError("schedule already exists") from error

    def update(self, scheduled: ScheduledJob, expected_version: int) -> int:
        self._validate_job(scheduled)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE schedules SET configuration_json = ?, version = version + 1
                WHERE project_id = ? AND job_id = ? AND version = ?
                """,
                (
                    self._encode(scheduled),
                    scheduled.job.project_id,
                    scheduled.job.job_id,
                    expected_version,
                ),
            )
            if cursor.rowcount != 1:
                if self._exists(scheduled.job.project_id, scheduled.job.job_id):
                    raise ValueError("schedule version conflict")
                raise KeyError("unknown schedule")
        return expected_version + 1

    def delete(self, project_id: str, job_id: str, expected_version: int) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM schedules
                WHERE project_id = ? AND job_id = ? AND version = ?
                """,
                (project_id, job_id, expected_version),
            )
            if cursor.rowcount != 1:
                if self._exists(project_id, job_id):
                    raise ValueError("schedule version conflict")
                raise KeyError("unknown schedule")

    def get(self, project_id: str, job_id: str) -> ScheduledJob:
        with self._lock:
            row = self._connection.execute(
                "SELECT configuration_json FROM schedules WHERE project_id = ? AND job_id = ?",
                (project_id, job_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown schedule: {}/{}".format(project_id, job_id))
        return self._decode(project_id, job_id, row["configuration_json"])

    def version(self, project_id: str, job_id: str) -> int:
        with self._lock:
            row = self._connection.execute(
                "SELECT version FROM schedules WHERE project_id = ? AND job_id = ?",
                (project_id, job_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown schedule: {}/{}".format(project_id, job_id))
        return row["version"]

    def scheduled_jobs(self) -> List[ScheduledJob]:
        # One read for the list and the configurations. Listing the keys and
        # then reading each one raced a schedule being replaced (deleted and
        # created again, as a re-registration does): the read found the row
        # gone, raised, and the scheduler loop died with it.
        with self._lock:
            rows = self._connection.execute(
                "SELECT project_id, job_id, configuration_json FROM schedules ORDER BY project_id, job_id"
            ).fetchall()
        scheduled = []
        for row in rows:
            try:
                scheduled.append(self._decode(row["project_id"], row["job_id"], row["configuration_json"]))
            except KeyError:
                # Its job was removed after the read: there is nothing to
                # schedule, and every other job still is.
                continue
        return scheduled

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def _validate_job(self, scheduled: ScheduledJob) -> None:
        current = self._registry.get_job(scheduled.job.project_id, scheduled.job.job_id)
        if current != scheduled.job:
            raise ValueError("schedule must reference the current job definition")

    def _exists(self, project_id: str, job_id: str) -> bool:
        return self._connection.execute(
            "SELECT 1 FROM schedules WHERE project_id = ? AND job_id = ?",
            (project_id, job_id),
        ).fetchone() is not None

    @staticmethod
    def _encode(scheduled: ScheduledJob) -> str:
        def timestamp(value: Optional[datetime]) -> Optional[str]:
            return value.isoformat() if value else None

        trigger = scheduled.time_trigger
        document = {
            "tenant_id": scheduled.tenant_id,
            "child_airflow_ref": scheduled.child_airflow_ref,
            "environment_name": scheduled.environment_name,
            "time_trigger": None if trigger is None else {
                "time_zone": trigger.time_zone,
                "cron": trigger.cron,
                "run_times": [value.isoformat() for value in trigger.run_times],
                "days_of_week": sorted(trigger.days_of_week),
                "months": sorted(trigger.months),
                "business_calendar_id": trigger.business_calendar_id,
                "include_calendar": trigger.include_calendar,
                "exclude_calendar": trigger.exclude_calendar,
                "nth_business_day": trigger.nth_business_day,
            },
            "dependencies": [
                {**asdict(item), "condition": item.condition.value}
                for item in scheduled.dependencies
            ],
            "dependency_logic": scheduled.dependency_logic.value,
            # The singular key stays for readers of previously written rows.
            "event_trigger": scheduled.event_trigger.event_key if scheduled.event_trigger else None,
            "event_triggers": [trigger.event_key for trigger in scheduled.event_triggers],
            "global_resource": asdict(scheduled.global_resource) if scheduled.global_resource else None,
            "local_trigger_details": dict(scheduled.local_trigger_details),
            "actions": [
                {"on": item.on.value, "action_type": item.action_type.value,
                 "parameters": dict(item.parameters)}
                for item in scheduled.actions
            ],
            "group_id": scheduled.group_id,
            "earliest_start": timestamp(scheduled.earliest_start),
            "latest_start": timestamp(scheduled.latest_start),
            "must_complete_by": timestamp(scheduled.must_complete_by),
            "misfire_policy": scheduled.misfire_policy.value,
        }
        return json.dumps(document, sort_keys=True, separators=(",", ":"))

    def _decode(self, project_id: str, job_id: str, payload: str) -> ScheduledJob:
        document: Mapping[str, object] = json.loads(payload)
        trigger_data = document["time_trigger"]
        trigger = None
        if trigger_data:
            trigger = TimeTrigger(
                time_zone=trigger_data["time_zone"],
                cron=trigger_data["cron"],
                run_times=tuple(time.fromisoformat(value) for value in trigger_data["run_times"]),
                days_of_week=frozenset(trigger_data["days_of_week"]),
                months=frozenset(trigger_data["months"]),
                business_calendar_id=trigger_data["business_calendar_id"],
                include_calendar=trigger_data["include_calendar"],
                exclude_calendar=trigger_data["exclude_calendar"],
                nth_business_day=trigger_data["nth_business_day"],
            )

        def timestamp(name: str) -> Optional[datetime]:
            value = document[name]
            return datetime.fromisoformat(value) if value else None

        return ScheduledJob(
            tenant_id=document["tenant_id"],
            child_airflow_ref=document["child_airflow_ref"],
            environment_name=document["environment_name"],
            job=self._registry.get_job(project_id, job_id),
            time_trigger=trigger,
            dependencies=tuple(
                JobDependency(
                    condition=DependencyCondition(item["condition"]),
                    job_id=item["job_id"],
                    named_token=item["named_token"],
                    group_id=item.get("group_id"),
                    cross_project=item["cross_project"],
                    project_id=item["project_id"],
                    exit_codes=item["exit_codes"],
                    lookback_seconds=item["lookback_seconds"],
                ) for item in document["dependencies"]
            ),
            dependency_logic=DependencyLogic(document["dependency_logic"]),
            # Rows written before multi-event support carry only the singular key.
            event_triggers=tuple(
                EventTrigger(key)
                for key in document.get(
                    "event_triggers",
                    [document["event_trigger"]] if document["event_trigger"] else [],
                )
            ),
            global_resource=ResourceRequirement(**document["global_resource"])
            if document["global_resource"] else None,
            local_trigger_details=document["local_trigger_details"],
            actions=tuple(
                JobAction(
                    on=ActionEvent(item["on"]),
                    action_type=ActionType(item["action_type"]),
                    parameters=item["parameters"],
                ) for item in document["actions"]
            ),
            group_id=document["group_id"],
            earliest_start=timestamp("earliest_start"),
            latest_start=timestamp("latest_start"),
            must_complete_by=timestamp("must_complete_by"),
            misfire_policy=MisfirePolicy(document["misfire_policy"]),
        )
