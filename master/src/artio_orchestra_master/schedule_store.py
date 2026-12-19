import json
from dataclasses import asdict, replace
from datetime import datetime, time
from threading import RLock
from typing import List, Mapping, Optional, Tuple

import psycopg

from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    DependencyCondition,
    DependencyLogic,
    JobAction,
    JobDependency,
    MisfirePolicy,
)
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.scheduler import EventTrigger, ResourceRequirement, ScheduledJob, TimeTrigger
from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


class PostgresScheduleStore:
    def __init__(self, registry: PostgresEnvironmentRegistry, dsn: str) -> None:
        self._registry = registry
        migrate_postgres_component(dsn, "schedules")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def register(self, scheduled: ScheduledJob) -> None:
        self._validate_job(scheduled)
        with self._lock:
            try:
                with self._connection:
                    self._connection.execute(
                        """
                        INSERT INTO schedules (project_id, job_id, configuration_json, version)
                        VALUES (%s, %s, %s, 1)
                        """,
                        (
                            scheduled.job.project_id,
                            scheduled.job.job_id,
                            self._encode(scheduled),
                        ),
                    )
            except psycopg.IntegrityError as error:
                raise ValueError("schedule already exists") from error

    def update(self, scheduled: ScheduledJob, expected_version: int) -> int:
        self._validate_job(scheduled)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE schedules SET configuration_json = %s, version = version + 1
                WHERE project_id = %s AND job_id = %s AND version = %s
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

    def register_pair(
        self,
        job: JobDefinition,
        expected_job_version: Optional[int],
        scheduled: ScheduledJob,
        expected_schedule_version: Optional[int],
        registration_id: str,
    ) -> Tuple[JobDefinition, int]:
        """Create or update a job and its schedule as one transaction.

        Each half is compared and swapped at the version its caller read
        (None: it must not exist yet), and either both are written or
        neither is. Before this a registrar changed the job, then the
        schedule, in two requests: a schedule refused after the job was
        accepted left the old schedule dispatching the new job, and a
        response lost in between left nobody knowing which half held.

        ``registration_id`` is the caller's name for this change, kept with
        the schedule, so a caller whose response was lost can read the
        pair back and tell whether its change is the one that holds.
        Returns the job as stored and the schedule's new version.
        """
        if scheduled.job.project_id != job.project_id or scheduled.job.job_id != job.job_id:
            raise ValueError("schedule must name the job it is registered with")
        self._registry.validate_job(job)
        with self._lock, self._connection:
            if expected_job_version is not None:
                job = replace(job, version=expected_job_version + 1)
            else:
                job = replace(job, version=1)
            self._registry.write_job(self._connection, job, expected_job_version)
            stored = self._registry.read_job(self._connection, job.project_id, job.job_id)
            document = self._encode(replace(scheduled, job=stored), registration_id)
            if expected_schedule_version is None:
                inserted = self._connection.execute(
                    """
                    INSERT INTO schedules (project_id, job_id, configuration_json, version)
                    VALUES (%s, %s, %s, 1)
                    ON CONFLICT (project_id, job_id) DO NOTHING
                    """,
                    (job.project_id, job.job_id, document),
                )
                if inserted.rowcount != 1:
                    raise ValueError("schedule already exists")
                version = 1
            else:
                cursor = self._connection.execute(
                    """
                    UPDATE schedules SET configuration_json = %s, version = version + 1
                    WHERE project_id = %s AND job_id = %s AND version = %s
                    """,
                    (document, job.project_id, job.job_id, expected_schedule_version),
                )
                if cursor.rowcount != 1:
                    if self._exists(job.project_id, job.job_id):
                        raise ValueError("schedule version conflict")
                    raise ValueError("schedule does not exist")
                version = expected_schedule_version + 1
        return stored, version

    def registration_id(self, project_id: str, job_id: str) -> Optional[str]:
        """The registration_id the schedule was last written with by
        register_pair; None when a plain create or update wrote it."""
        with self._lock:
            row = self._connection.execute(
                "SELECT configuration_json FROM schedules WHERE project_id = %s AND job_id = %s",
                (project_id, job_id),
            ).fetchone()
        if row is None:
            raise KeyError("unknown schedule: {}/{}".format(project_id, job_id))
        return json.loads(row["configuration_json"]).get("registration_id")

    def delete(self, project_id: str, job_id: str, expected_version: int) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM schedules
                WHERE project_id = %s AND job_id = %s AND version = %s
                """,
                (project_id, job_id, expected_version),
            )
            if cursor.rowcount != 1:
                if self._exists(project_id, job_id):
                    raise ValueError("schedule version conflict")
                raise KeyError("unknown schedule")

    def get(self, project_id: str, job_id: str) -> ScheduledJob:
        # The schedule and its job from one snapshot, as in scheduled_jobs:
        # a run request is dispatched from what this returns.
        with self._lock, self._connection:
            self._connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            row = self._connection.execute(
                "SELECT configuration_json FROM schedules WHERE project_id = %s AND job_id = %s",
                (project_id, job_id),
            ).fetchone()
            if row is None:
                raise KeyError("unknown schedule: {}/{}".format(project_id, job_id))
            job = self._registry.read_job(self._connection, project_id, job_id)
            return self._decode(project_id, job_id, row["configuration_json"], job)

    def version(self, project_id: str, job_id: str) -> int:
        with self._lock:
            row = self._connection.execute(
                "SELECT version FROM schedules WHERE project_id = %s AND job_id = %s",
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
        #
        # And one snapshot for each schedule and its job: they are read in a
        # single repeatable-read transaction on this store's connection. A
        # job and schedule registered together (register_pair) commit
        # together, and a read that took the schedule before that commit and
        # the job after it would have dispatched the new job on the old
        # schedule.
        with self._lock, self._connection:
            self._connection.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
            rows = self._connection.execute(
                "SELECT project_id, job_id, configuration_json FROM schedules ORDER BY project_id, job_id"
            ).fetchall()
            scheduled = []
            for row in rows:
                try:
                    job = self._registry.read_job(self._connection, row["project_id"], row["job_id"])
                except KeyError:
                    # Its job was removed: there is nothing to schedule, and
                    # every other job still is.
                    continue
                scheduled.append(
                    self._decode(row["project_id"], row["job_id"], row["configuration_json"], job)
                )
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
            "SELECT 1 FROM schedules WHERE project_id = %s AND job_id = %s",
            (project_id, job_id),
        ).fetchone() is not None

    @staticmethod
    def _encode(scheduled: ScheduledJob, registration_id: Optional[str] = None) -> str:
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
        if registration_id is not None:
            document["registration_id"] = registration_id
        return json.dumps(document, sort_keys=True, separators=(",", ":"))

    def _decode(
        self, project_id: str, job_id: str, payload: str, job: Optional[JobDefinition] = None
    ) -> ScheduledJob:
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
            job=job if job is not None else self._registry.get_job(project_id, job_id),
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
