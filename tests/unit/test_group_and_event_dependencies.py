"""Group dependencies and multi-event triggers.

A group dependency gates a schedule on every member of a `group_id`, which is
what Control-M and Tidal group conditions mean operationally. Multiple event
triggers are an OR: any one of the configured events releases the schedule.
"""

from datetime import datetime, timedelta, timezone

import pytest
from fastapi.testclient import TestClient

from artio_orchestra_master.api import create_api
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_core import (
    DependencyCondition,
    ExecutionMode,
    JobDependency,
    LaunchSpec,
    OutcomeStatus,
    RuntimeType,
    TriggerType,
)
from artio_orchestra_master import (
    EventTrigger,
    JobDefinition,
    MasterScheduler,
    ScheduledJob,
    SchedulerState,
    TimeTrigger,
)
from artio_orchestra_master.scheduler import scheduled_trigger_type
from artio_orchestra_master.scheduler_loop import _group_members
from artio_orchestra_calendar import CalendarRegistry


NOW = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)


class RecordingDispatcher:
    def __init__(self) -> None:
        self.work = []

    def dispatch(self, work, preferred_agent=None):
        self.work.append(work)
        return work


def job(job_id: str = "rollup", project_id: str = "finance") -> JobDefinition:
    return JobDefinition(
        job_id=job_id,
        name=job_id,
        project_id=project_id,
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:latest",
            command=["python", "-m", "ledger"],
            runtime_identity_ref="irsa:finance",
        ),
    )


def scheduled(**changes) -> ScheduledJob:
    base = dict(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=job(),
    )
    base.update(changes)
    return ScheduledJob(**base)


def scheduler() -> MasterScheduler:
    return MasterScheduler(CalendarRegistry(()), RecordingDispatcher())


def group_dependency(**changes) -> JobDependency:
    values = dict(condition=DependencyCondition.SUCCESS, group_id="nightly-extracts")
    values.update(changes)
    return JobDependency(**values)


def state(**changes) -> SchedulerState:
    values = dict(
        group_members={("finance", "nightly-extracts"): ("extract-a", "extract-b")},
    )
    values.update(changes)
    return SchedulerState(**values)


def test_dependency_requires_exactly_one_target() -> None:
    with pytest.raises(ValueError, match="exactly one"):
        JobDependency(condition=DependencyCondition.SUCCESS)
    with pytest.raises(ValueError, match="exactly one"):
        JobDependency(
            condition=DependencyCondition.SUCCESS, job_id="a", group_id="nightly-extracts"
        )
    assert JobDependency(condition=DependencyCondition.SUCCESS, group_id="g").group_id == "g"


def test_group_dependency_waits_for_every_member() -> None:
    plan = scheduled(dependencies=(group_dependency(),))

    partial = state(outcomes={("finance", "extract-a"): OutcomeStatus.SUCCESS})
    assert "dependencies-not-ready" in scheduler().evaluate(plan, NOW, partial).reasons

    complete = state(outcomes={
        ("finance", "extract-a"): OutcomeStatus.SUCCESS,
        ("finance", "extract-b"): OutcomeStatus.SUCCESS,
    })
    assert scheduler().evaluate(plan, NOW, complete).ready


def test_group_dependency_is_never_met_by_an_unknown_or_empty_group() -> None:
    plan = scheduled(dependencies=(group_dependency(group_id="does-not-exist"),))

    # Releasing work because a group has no members would silently skip the gate.
    assert not scheduler().evaluate(plan, NOW, state()).ready
    empty = state(group_members={("finance", "does-not-exist"): ()})
    assert not scheduler().evaluate(plan, NOW, empty).ready


def test_group_dependency_applies_condition_and_predicates_per_member() -> None:
    plan = scheduled(dependencies=(group_dependency(exit_codes=[0]),))
    mixed = state(
        outcomes={
            ("finance", "extract-a"): OutcomeStatus.SUCCESS,
            ("finance", "extract-b"): OutcomeStatus.SUCCESS,
        },
        exit_codes={("finance", "extract-a"): 0, ("finance", "extract-b"): 3},
    )
    assert not scheduler().evaluate(plan, NOW, mixed).ready

    accepted = state(
        outcomes={
            ("finance", "extract-a"): OutcomeStatus.SUCCESS,
            ("finance", "extract-b"): OutcomeStatus.SUCCESS,
        },
        exit_codes={("finance", "extract-a"): 0, ("finance", "extract-b"): 0},
    )
    assert scheduler().evaluate(plan, NOW, accepted).ready


def test_group_dependency_honours_lookback_for_every_member() -> None:
    plan = scheduled(dependencies=(group_dependency(lookback_seconds=600),))
    outcomes = {
        ("finance", "extract-a"): OutcomeStatus.SUCCESS,
        ("finance", "extract-b"): OutcomeStatus.SUCCESS,
    }
    stale = state(
        outcomes=outcomes,
        outcome_times={
            ("finance", "extract-a"): NOW - timedelta(minutes=2),
            ("finance", "extract-b"): NOW - timedelta(hours=4),
        },
    )
    assert not scheduler().evaluate(plan, NOW, stale).ready

    fresh = state(
        outcomes=outcomes,
        outcome_times={
            ("finance", "extract-a"): NOW - timedelta(minutes=2),
            ("finance", "extract-b"): NOW - timedelta(minutes=5),
        },
    )
    assert scheduler().evaluate(plan, NOW, fresh).ready


def test_group_members_are_collected_from_schedules() -> None:
    members = _group_members([
        scheduled(job=job("extract-b"), group_id="nightly-extracts", time_trigger=TimeTrigger(time_zone="UTC", cron="0 1 * * *")),
        scheduled(job=job("extract-a"), group_id="nightly-extracts", time_trigger=TimeTrigger(time_zone="UTC", cron="0 1 * * *")),
        scheduled(job=job("unrelated"), time_trigger=TimeTrigger(time_zone="UTC", cron="0 1 * * *")),
    ])

    assert members == {("finance", "nightly-extracts"): ("extract-a", "extract-b")}


def test_any_configured_event_releases_the_schedule() -> None:
    plan = scheduled(event_triggers=(EventTrigger("ledger.ready"), EventTrigger("fx.published")))

    assert "event-not-ready" in scheduler().evaluate(plan, NOW, SchedulerState()).reasons
    fired = SchedulerState(events=frozenset({"fx.published"}))
    assert scheduler().evaluate(plan, NOW, fired).ready
    scoped = SchedulerState(project_events=frozenset({("finance", "ledger.ready")}))
    assert scheduler().evaluate(plan, NOW, scoped).ready


def test_dispatch_records_which_event_fired() -> None:
    plan = scheduled(event_triggers=(EventTrigger("ledger.ready"), EventTrigger("fx.published")))
    work = scheduler().dispatch_if_ready(
        plan, NOW, SchedulerState(events=frozenset({"fx.published"}))
    )

    assert work is not None
    assert work.trigger_context.trigger_type is TriggerType.EVENT
    assert work.trigger_context.details["event_key"] == "fx.published"
    assert work.trigger_context.details["event_keys"] == "ledger.ready,fx.published"


def test_single_event_trigger_still_works_and_is_normalised() -> None:
    plan = scheduled(event_trigger=EventTrigger("ledger.ready"))

    assert plan.event_triggers == (EventTrigger("ledger.ready"),)
    assert plan.event_trigger == EventTrigger("ledger.ready")
    assert scheduled_trigger_type(plan) is TriggerType.EVENT
    assert scheduler().evaluate(plan, NOW, SchedulerState(events=frozenset({"ledger.ready"}))).ready


def test_duplicate_event_triggers_are_rejected() -> None:
    with pytest.raises(ValueError, match="distinct"):
        scheduled(event_triggers=(EventTrigger("ledger.ready"), EventTrigger("ledger.ready")))


# --- API and persistence ---------------------------------------------------

def api_client(postgres_dsn):
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    client = TestClient(create_api(registry, PostgresScheduleStore(registry, postgres_dsn)))
    client.post("/projects/finance/environments", headers=HEADERS, json={
        "environment_id": "finance-prod",
        "name": "Finance Kubernetes",
        "kind": "K8S_CLUSTER",
        "region": "us-east-1",
        "runtime_identity_ref": "irsa:finance-runtime",
        "serving_agents": ["finance-agent-a"],
        "endpoints": {},
    })
    return client


def api_job(client, job_id: str) -> None:
    client.post("/projects/finance/jobs", headers=HEADERS, json={
        "job_id": job_id,
        "name": job_id,
        "job_type": "batch",
        "launch_spec": {
            "runtime_type": "PYTHON",
            "target_environment_ref": "finance-prod",
            "execution_mode": "LOCAL_POD",
            "image": "registry.example/jobs:latest",
            "command": ["python", "-m", "jobs"],
        },
        "dependencies": [],
        "priority": 0,
        "retries": 0,
        "extra_attributes_base64": "",
        "enabled": True,
    })


# Registering an environment is a settings change, so this operator holds the
# administrator role as well as the write one.
HEADERS = {"X-Artio-Orchestra-Project-ID": "finance", "X-Artio-Orchestra-Operator-ID": "rajesh",
           "X-Artio-Orchestra-Operator-Roles": "artio-orchestra-admins"}
BASE_SCHEDULE = {
    "tenant_id": "xogta",
    "child_airflow_ref": "finance-child",
    "environment_name": "production",
}


def test_api_round_trips_group_dependencies_and_event_lists(postgres_dsn) -> None:
    client = api_client(postgres_dsn)
    api_job(client, "rollup")

    created = client.post("/projects/finance/jobs/rollup/schedule", headers=HEADERS, json=dict(
        BASE_SCHEDULE,
        dependencies=[{"condition": "SUCCESS", "group_id": "nightly-extracts"}],
        event_triggers=[{"event_key": "ledger.ready"}, {"event_key": "fx.published"}],
    ))

    assert created.status_code == 201
    body = created.json()
    assert body["dependencies"][0]["group_id"] == "nightly-extracts"
    assert [item["event_key"] for item in body["event_triggers"]] == ["ledger.ready", "fx.published"]

    # Values survive the store, not just the response model.
    fetched = client.get("/projects/finance/schedules", headers=HEADERS).json()[0]
    assert fetched["dependencies"][0]["group_id"] == "nightly-extracts"
    assert [item["event_key"] for item in fetched["event_triggers"]] == ["ledger.ready", "fx.published"]


def test_api_still_accepts_a_single_event_trigger(postgres_dsn) -> None:
    client = api_client(postgres_dsn)
    api_job(client, "rollup")

    created = client.post("/projects/finance/jobs/rollup/schedule", headers=HEADERS, json=dict(
        BASE_SCHEDULE, event_trigger={"event_key": "ledger.ready"},
    ))

    assert created.status_code == 201
    assert [item["event_key"] for item in created.json()["event_triggers"]] == ["ledger.ready"]


def test_api_rejects_a_schedule_depending_on_its_own_group(postgres_dsn) -> None:
    client = api_client(postgres_dsn)
    api_job(client, "rollup")

    rejected = client.post("/projects/finance/jobs/rollup/schedule", headers=HEADERS, json=dict(
        BASE_SCHEDULE,
        group_id="nightly-extracts",
        dependencies=[{"condition": "SUCCESS", "group_id": "nightly-extracts"}],
    ))

    # The API reports schedule validation failures as conflicts.
    assert rejected.status_code == 409
    assert "group it belongs to" in rejected.json()["detail"]


def test_api_rejects_a_dependency_without_a_target(postgres_dsn) -> None:
    client = api_client(postgres_dsn)
    api_job(client, "rollup")

    rejected = client.post("/projects/finance/jobs/rollup/schedule", headers=HEADERS, json=dict(
        BASE_SCHEDULE, dependencies=[{"condition": "SUCCESS"}],
    ))

    assert rejected.status_code == 409
    assert "exactly one" in rejected.json()["detail"]
