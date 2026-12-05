from dataclasses import replace
from datetime import datetime, time, timezone

import pytest

from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    DependencyCondition,
    DependencyLogic,
    ExecutionMode,
    JobAction,
    JobDependency,
    LaunchSpec,
    MisfirePolicy,
    RuntimeType,
)
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.registry import (
    EnvironmentKind,
    JobDefinition,
    TargetEnvironment,
)
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_master.scheduler import EventTrigger, ResourceRequirement, ScheduledJob, TimeTrigger


def registry(postgres_dsn) -> PostgresEnvironmentRegistry:
    value = PostgresEnvironmentRegistry(postgres_dsn)
    value.register(
        TargetEnvironment(
            environment_id="finance-prod",
            name="Finance production",
            kind=EnvironmentKind.K8S_CLUSTER,
            project_id="finance",
            region="us-east-1",
            runtime_identity_ref="irsa:finance",
            serving_agents=("finance-agent",),
        )
    )
    value.register_job(
        JobDefinition(
            job_id="daily-ledger",
            name="Daily ledger",
            project_id="finance",
            job_type="batch",
            launch_spec=LaunchSpec(
                runtime_type=RuntimeType.PYTHON,
                target_environment_ref="finance-prod",
                execution_mode=ExecutionMode.LOCAL_POD,
                image="registry.example/ledger:v1",
            ),
        )
    )
    return value


def schedule(job: JobDefinition) -> ScheduledJob:
    return ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=job,
        time_trigger=TimeTrigger(
            time_zone="America/New_York",
            run_times=(time(9, 30),),
            days_of_week=frozenset({0, 1, 2, 3, 4}),
            months=frozenset({1, 7}),
            business_calendar_id="us-business-days",
            nth_business_day=-1,
        ),
        dependencies=(
            JobDependency(
                named_token="ledger.ready",
                condition=DependencyCondition.SUCCESS,
                lookback_seconds=3600,
            ),
        ),
        dependency_logic=DependencyLogic.ALL,
        event_trigger=EventTrigger("ledger.requested"),
        global_resource=ResourceRequirement("finance-slots", amount=2),
        local_trigger_details={"watch_path": "/landing", "file_pattern": "*.ready"},
        actions=(
            JobAction(
                on=ActionEvent.FAILURE,
                action_type=ActionType.NOTIFY,
                parameters={"channel": "finance-ops"},
            ),
        ),
        group_id="daily-close",
        earliest_start=datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc),
        latest_start=datetime(2026, 7, 31, 14, 0, tzinfo=timezone.utc),
        must_complete_by=datetime(2026, 7, 31, 15, 0, tzinfo=timezone.utc),
        misfire_policy=MisfirePolicy.RUN_ONCE,
    )


def test_schedule_configuration_survives_reopen(postgres_dsn) -> None:
    jobs = registry(postgres_dsn)
    expected = schedule(jobs.get_job("finance", "daily-ledger"))
    store = PostgresScheduleStore(jobs, postgres_dsn)
    store.register(expected)
    store.close()

    reopened = PostgresScheduleStore(jobs, postgres_dsn)
    assert reopened.get("finance", "daily-ledger") == expected
    assert reopened.scheduled_jobs() == [expected]
    assert reopened.version("finance", "daily-ledger") == 1
    reopened.close()


def test_schedule_update_versions_and_resolves_current_job(postgres_dsn) -> None:
    jobs = registry(postgres_dsn)
    current_job = jobs.get_job("finance", "daily-ledger")
    store = PostgresScheduleStore(jobs, postgres_dsn)
    store.register(schedule(current_job))

    updated_schedule = replace(schedule(current_job), group_id="month-end")
    assert store.update(updated_schedule, expected_version=1) == 2
    with pytest.raises(ValueError, match="version conflict"):
        store.update(updated_schedule, expected_version=1)

    updated_job = jobs.update_job(
        replace(current_job, priority=90),
        expected_version=1,
    )
    loaded = store.get("finance", "daily-ledger")
    assert loaded.job == updated_job
    assert loaded.group_id == "month-end"


def test_schedule_delete_requires_current_version(postgres_dsn) -> None:
    jobs = registry(postgres_dsn)
    store = PostgresScheduleStore(jobs, postgres_dsn)
    store.register(schedule(jobs.get_job("finance", "daily-ledger")))

    with pytest.raises(ValueError, match="version conflict"):
        store.delete("finance", "daily-ledger", expected_version=2)

    store.delete("finance", "daily-ledger", expected_version=1)

    assert store.scheduled_jobs() == []
    with pytest.raises(KeyError, match="unknown schedule"):
        store.delete("finance", "daily-ledger", expected_version=1)


def test_schedule_rejects_stale_or_unknown_job_definition(postgres_dsn) -> None:
    jobs = registry(postgres_dsn)
    current = jobs.get_job("finance", "daily-ledger")
    store = PostgresScheduleStore(jobs, postgres_dsn)

    with pytest.raises(ValueError, match="current job definition"):
        store.register(schedule(replace(current, priority=10)))


def test_scheduled_jobs_reads_each_schedule_with_the_list(postgres_dsn) -> None:
    # A re-registration replaces a schedule by deleting it and creating it
    # again. The scheduler's pass listed the keys and then read each one, so
    # a schedule replaced in between was "unknown", the KeyError escaped, and
    # the scheduler process died. The list and the configurations are one
    # read now: a per-key read in the pass is the race, so it must not happen.
    jobs = registry(postgres_dsn)
    store = PostgresScheduleStore(jobs, postgres_dsn)
    expected = schedule(jobs.get_job("finance", "daily-ledger"))
    store.register(expected)

    def gone(project_id, job_id):
        raise KeyError("unknown schedule: {}/{}".format(project_id, job_id))

    store.get = gone
    assert store.scheduled_jobs() == [expected]
