import json
from datetime import datetime, time, timezone

import pytest

from artio_orchestra_core import ActionEvent, ActionType, DependencyCondition, DependencyLogic, RuntimeType
from artio_orchestra_migration.tidal import (
    TidalEnvironmentBinding,
    TidalImportContext,
    import_tidal_json,
    import_tidal_xml,
)
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.registry import EnvironmentKind, TargetEnvironment
from artio_orchestra_master.schedule_store import PostgresScheduleStore


def context() -> TidalImportContext:
    return TidalImportContext(
        project_id="finance",
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        time_zone="America/New_York",
        default_binding=TidalEnvironmentBinding(
            target_environment_ref="finance-default",
            image="registry.example/shell:1",
        ),
        agents={
            "finance-agent-a": TidalEnvironmentBinding(
                target_environment_ref="finance-eks-a",
                image="registry.example/finance-shell:2",
                runtime_identity_ref="irsa:finance-a",
            )
        },
        agent_lists={
            "finance-agents": TidalEnvironmentBinding(
                target_environment_ref="finance-eks-ha",
                image="registry.example/finance-shell:2",
                runtime_identity_ref="irsa:finance-ha",
            )
        },
    )


def test_imports_group_job_with_calendar_guards_dependencies_and_actions() -> None:
    document = {
        "groups": [
            {
                "name": "DailyClose",
                "jobs": [
                    {
                        "id": "daily_ledger",
                        "name": "Daily ledger",
                        "type": "command",
                        "command": "/opt/jobs/ledger.sh --close",
                        "agent_list": "finance-agents",
                        "retries": 2,
                        "timeout_seconds": 3600,
                        "calendar": {
                            "run_times": ["09:30", "17:00"],
                            "weekdays": ["MON", "TUE", "WED", "THU", "FRI"],
                            "months": ["JAN", "JUL"],
                            "calendar_id": "us-business-days",
                        },
                        "time_dependency": {
                            "earliest_start": "2026-07-29T13:00:00Z",
                            "latest_start": "2026-07-29T14:00:00Z",
                            "must_complete_by": "2026-07-29T15:00:00Z",
                        },
                        "dependency_logic": "all",
                        "dependencies": [
                            {"type": "job", "job_id": "extract", "condition": "success"},
                            {"type": "job", "job_id": "rates", "condition": "done"},
                            {
                                "type": "file",
                                "path": "/landing",
                                "pattern": "*.ready",
                                "event": "arrival",
                                "min_size": 128,
                                "stable_for": 30,
                            },
                            {"type": "variable", "name": "ledger.enabled"},
                        ],
                        "events": ["ledger.closed"],
                        "actions": [
                            {"on": "failure", "type": "notify", "channel": "finance-ops"},
                            {"on": "late", "type": "rerun"},
                            {
                                "on": "sla_breach",
                                "type": "set_signal",
                                "signal": "ledger.sla",
                            },
                        ],
                    }
                ],
            }
        ]
    }

    imported = import_tidal_json(json.dumps(document), context())[0]

    assert imported.job.job_id == "daily_ledger"
    assert imported.job.name == "Daily ledger"
    assert imported.job.launch_spec.runtime_type is RuntimeType.SHELL
    assert imported.job.launch_spec.target_environment_ref == "finance-eks-ha"
    assert imported.job.launch_spec.runtime_identity_ref == "irsa:finance-ha"
    assert imported.job.launch_spec.command == [
        "/bin/sh",
        "-c",
        "/opt/jobs/ledger.sh --close",
    ]
    assert imported.job.dependencies == ("extract", "rates")
    assert (imported.job.timeout_seconds, imported.job.enabled) == (3600, True)
    assert imported.job.recovery_policy.restart is True
    assert imported.warnings == (
        "daily_ledger: retries is 2; imported as recovery_policy.restart, which retries a failed run once",)

    assert imported.schedule is not None
    assert imported.schedule.group_id == "DailyClose"
    assert imported.schedule.dependency_logic is DependencyLogic.ALL
    assert [item.condition for item in imported.schedule.dependencies] == [
        DependencyCondition.SUCCESS,
        DependencyCondition.DONE,
    ]
    assert imported.schedule.local_trigger_details == {
        "watch_path": "/landing",
        "file_pattern": "*.ready",
        "event": "arrival",
        "min_size": "128",
        "stable_for": "30",
    }
    assert imported.schedule.event_trigger is not None
    assert imported.schedule.event_trigger.event_key == "variable:ledger.enabled"
    assert imported.schedule.time_trigger is not None
    assert imported.schedule.time_trigger.run_times == (time(9, 30), time(17, 0))
    assert imported.schedule.time_trigger.days_of_week == frozenset({0, 1, 2, 3, 4})
    assert imported.schedule.time_trigger.months == frozenset({1, 7})
    assert imported.schedule.time_trigger.business_calendar_id == "us-business-days"
    assert imported.schedule.earliest_start == datetime(2026, 7, 29, 13, tzinfo=timezone.utc)
    assert imported.schedule.latest_start == datetime(2026, 7, 29, 14, tzinfo=timezone.utc)
    assert imported.schedule.must_complete_by == datetime(2026, 7, 29, 15, tzinfo=timezone.utc)
    assert [item.action_type for item in imported.schedule.actions] == [
        ActionType.SET_SIGNAL,
        ActionType.NOTIFY,
        ActionType.RERUN,
        ActionType.SET_SIGNAL,
    ]
    assert imported.schedule.actions[0].parameters == {"signal": "ledger.closed"}
    assert imported.schedule.actions[1].on is ActionEvent.FAILURE


def test_imports_top_level_manual_job_with_agent_binding() -> None:
    imported = import_tidal_json(
        json.dumps(
            {
                "jobs": [
                    {
                        "id": "adhoc_rebuild",
                        "type": "command",
                        "command": "python /opt/jobs/rebuild.py",
                        "agent": "finance-agent-a",
                        "enabled": False,
                    }
                ]
            }
        ),
        context(),
    )[0]

    assert imported.job.launch_spec.target_environment_ref == "finance-eks-a"
    assert imported.job.enabled is False
    assert imported.schedule is None


def test_imported_schedule_survives_registry_persistence(postgres_dsn) -> None:
    imported = import_tidal_json(
        json.dumps(
            {
                "jobs": [
                    {
                        "id": "file_arrival",
                        "type": "command",
                        "command": "/opt/jobs/load.sh",
                        "calendar": {"run_times": ["09:00"]},
                        "dependencies": [
                            {"type": "file", "path": "/landing", "pattern": "*.ready"},
                            {"type": "event", "name": "load.requested"},
                        ],
                        "actions": [
                            {"on": "failure", "type": "notify", "channel": "data-ops"}
                        ],
                    }
                ]
            }
        ),
        context(),
    )[0]
    assert imported.schedule is not None
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    registry.register(
        TargetEnvironment(
            environment_id="finance-default",
            name="Finance default",
            kind=EnvironmentKind.K8S_CLUSTER,
            project_id="finance",
            region="us-east-1",
            runtime_identity_ref="irsa:finance-default",
            serving_agents=("finance-agent",),
        )
    )
    registry.register_job(imported.job)
    store = PostgresScheduleStore(registry, postgres_dsn)
    store.register(imported.schedule)
    store.close()

    reopened = PostgresScheduleStore(registry, postgres_dsn)
    assert reopened.get("finance", "file_arrival") == imported.schedule
    reopened.close()


@pytest.mark.parametrize(
    ("job", "message"),
    [
        (
            {"id": "unknown_agent", "type": "command", "command": "true", "agent": "missing"},
            "unknown agent",
        ),
        (
            {
                "id": "ambiguous_agent",
                "type": "command",
                "command": "true",
                "agent": "finance-agent-a",
                "agent_list": "finance-agents",
            },
            "either agent or agent_list",
        ),
        (
            {
                "id": "two_files",
                "type": "command",
                "command": "true",
                "dependencies": [
                    {"type": "file", "path": "/one"},
                    {"type": "file", "path": "/two"},
                ],
            },
            "only one file dependency",
        ),
        (
            {
                "id": "two_events",
                "type": "command",
                "command": "true",
                "dependencies": [
                    {"type": "variable", "name": "one"},
                    {"type": "event", "name": "two"},
                ],
            },
            "only one variable or event dependency",
        ),
        (
            {
                "id": "bad_file_event",
                "type": "command",
                "command": "true",
                "dependencies": [{"type": "file", "path": "/one", "event": "create"}],
            },
            "unsupported file dependency event",
        ),
        (
            {
                "id": "naive_guard",
                "type": "command",
                "command": "true",
                "calendar": {"run_times": ["09:00"]},
                "time_dependency": {"earliest_start": "2026-07-29T09:00:00"},
            },
            "must include a time zone",
        ),
        (
            {
                "id": "action_only",
                "type": "command",
                "command": "true",
                "events": ["done"],
            },
            "actions and time guards require an imported trigger",
        ),
        (
            {"id": "unsupported", "type": "java", "command": "java -jar app.jar"},
            "unsupported Tidal job type",
        ),
    ],
)
def test_rejects_exports_that_cannot_be_mapped_safely(job: object, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        import_tidal_json(json.dumps({"jobs": [job]}), context())


def test_rejects_duplicate_job_ids_across_groups() -> None:
    document = {
        "groups": [
            {"name": "one", "jobs": [{"id": "same", "type": "command", "command": "true"}]},
            {"name": "two", "jobs": [{"id": "same", "type": "command", "command": "true"}]},
        ]
    }

    with pytest.raises(ValueError, match="duplicate Tidal job id"):
        import_tidal_json(json.dumps(document), context())

def test_imports_documented_tes_xml_contract() -> None:
    from pathlib import Path

    document = (
        Path(__file__).parent / "fixtures" / "tidal" / "tes_cold_chain_jobs.xml"
    ).read_text()

    imported = import_tidal_xml(document, context())

    by_id = {item.job.job_id: item for item in imported}
    assert set(by_id) == {"dock_temp_poll", "dock_temp_archive", "cold_chain_rollup"}

    cyclic = by_id["dock_temp_poll"]
    assert cyclic.job.name == "Poll dock temperature sensors"
    assert cyclic.job.launch_spec.command == [
        "/bin/sh", "-c", "/opt/coldchain/bin/poll-sensors.sh --dock all"
    ]
    assert cyclic.job.timeout_seconds == 2700
    assert cyclic.job.launch_spec.resources.max_concurrent == 3
    # An agent id with no configured agent list keeps the default binding.
    assert cyclic.job.launch_spec.target_environment_ref == "finance-default"
    assert cyclic.schedule.group_id == "Cold Chain"
    # Even 15-minute repeat intervals map to exact cron steps.
    assert cyclic.schedule.time_trigger.cron == "*/15 * * * *"

    disabled = by_id["dock_temp_archive"]
    assert disabled.job.enabled is False
    assert disabled.schedule is None

    # Whole-hour intervals that divide the day map to hour steps, and a
    # configured agent list selects its binding.
    rollup = by_id["cold_chain_rollup"]
    assert rollup.schedule.time_trigger.cron == "0 */2 * * *"
    assert rollup.schedule.group_id is None
    assert rollup.job.launch_spec.target_environment_ref == "finance-eks-ha"
    assert rollup.job.launch_spec.runtime_identity_ref == "irsa:finance-ha"


def test_rejects_tes_xml_with_uneven_repeat_interval() -> None:
    document = """<?xml version="1.0"?>
    <entry xmlns="http://purl.org/atom/ns#">
    <tes:Job.create xmlns:tes="http://www.tidalsoftware.com/client/tesservlet">
    <tes:job>
    <tes:name>odd</tes:name>
    <tes:type>2</tes:type>
    <tes:command>true</tes:command>
    <tes:repeatinterval>45</tes:repeatinterval>
    </tes:job>
    </tes:Job.create>
    </entry>"""

    with pytest.raises(ValueError, match="no exact cron step"):
        import_tidal_xml(document, context())
