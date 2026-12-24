import json
from datetime import time

import pytest

from artio_orchestra_core import ActionEvent, ActionType, LockMode, RuntimeType
from artio_orchestra_migration.controlm import (
    ControlMEnvironmentBinding,
    ControlMImportContext,
    import_controlm_json,
)


def context() -> ControlMImportContext:
    return ControlMImportContext(
        project_id="finance",
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        time_zone="America/New_York",
        default_binding=ControlMEnvironmentBinding(
            target_environment_ref="finance-default",
            image="registry.example/shell:1",
        ),
        connection_profiles={
            "finance-prod": ControlMEnvironmentBinding(
                target_environment_ref="finance-eks",
                image="registry.example/finance-shell:2",
                runtime_identity_ref="irsa:finance",
            )
        },
    )


def test_imports_folder_command_job_with_events_resources_and_actions() -> None:
    document = {
        "DailyClose": {
            "Type": "SmartFolder",
            "ControlmServer": "finance-ctm",
            "Description": "Finance daily close",
            "Defaults": {"ConnectionProfile": "finance-prod"},
            "daily_ledger": {
                "Type": "Job:Command",
                "Description": "Daily ledger",
                "Command": "/opt/jobs/ledger.sh --close",
                "RerunLimit": "2",
                "When": {
                    "FromTime": "0930",
                    "WeekDays": ["MON", "TUE", "WED", "THU", "FRI"],
                    "Months": ["JAN", "JUL"],
                    "Calendar": "us-business-days",
                },
                "EventsToWaitFor": {
                    "Events": [
                        {"Event": "ledger.extracted", "Date": "OrderDate"},
                        {"Event": "rates.loaded", "Date": "OrderDate"},
                    ]
                },
                "EventsToAdd": [{"Event": "ledger.closed", "Date": "OrderDate"}],
                "QuantitativeResources": [{"Resource": "finance-slots", "Quantity": "2"}],
                "ControlResources": [{"Resource": "ledger-close", "Type": "Exclusive"}],
                "IfActions": [
                    {
                        "If": "EndedNotOK",
                        "Do": {"Type": "Action:Notify", "Destination": "finance-ops"},
                    },
                    {"If": "Late", "Do": {"Type": "Action:Rerun"}},
                    {
                        "If": "EndedNotOK",
                        "Do": {
                            "Type": "Action:AddEvents",
                            "Events": [
                                {"Event": "ledger.failed", "Date": "OrderDate"},
                                "finance.attention",
                            ],
                        },
                    },
                    {
                        "If": "EndedOK",
                        "Do": {
                            "Type": "Action:Run",
                            "Folder": "DailyClose",
                            "Job": "settlement_report",
                        },
                    },
                ],
            },
            "settlement_report": {
                "Type": "Job:Command",
                "Command": "/opt/jobs/settlement-report.sh",
            },
        }
    }

    imported = import_controlm_json(json.dumps(document), context())[0]

    assert imported.job.job_id == "daily_ledger"
    assert imported.job.name == "Daily ledger"
    assert imported.job.launch_spec.runtime_type is RuntimeType.SHELL
    assert imported.job.launch_spec.target_environment_ref == "finance-eks"
    assert imported.job.launch_spec.image == "registry.example/finance-shell:2"
    assert imported.job.launch_spec.runtime_identity_ref == "irsa:finance"
    assert imported.job.launch_spec.command == [
        "/bin/sh",
        "-c",
        "/opt/jobs/ledger.sh --close",
    ]
    assert imported.job.launch_spec.resources.pool == "ledger-close"
    assert imported.job.launch_spec.resources.lock_mode is LockMode.EXCLUSIVE
    assert imported.job.recovery_policy.restart is True
    assert "RerunLimit is 2" in imported.warnings[0] and "once" in imported.warnings[0]
    assert imported.job.dependencies == ()

    assert imported.schedule is not None
    assert imported.schedule.group_id == "DailyClose"
    assert [item.named_token for item in imported.schedule.dependencies] == [
        "ledger.extracted",
        "rates.loaded",
    ]
    assert imported.schedule.global_resource is not None
    assert (imported.schedule.global_resource.resource, imported.schedule.global_resource.amount) == (
        "finance-slots",
        2,
    )
    assert imported.schedule.time_trigger is not None
    # Weekday + time selections compile into an exact cron expression.
    assert imported.schedule.time_trigger.cron == "30 9 * * 0,1,2,3,4"
    assert imported.schedule.time_trigger.run_times == ()
    assert imported.schedule.time_trigger.months == frozenset({1, 7})
    assert imported.schedule.time_trigger.business_calendar_id == "us-business-days"
    assert imported.schedule.actions[0].action_type is ActionType.SET_SIGNAL
    assert imported.schedule.actions[0].parameters == {"signal": "ledger.closed"}
    assert imported.schedule.actions[1].on is ActionEvent.FAILURE
    assert imported.schedule.actions[1].action_type is ActionType.NOTIFY
    assert imported.schedule.actions[1].parameters == {"channel": "finance-ops"}
    assert imported.schedule.actions[2].on is ActionEvent.LATE
    assert imported.schedule.actions[2].action_type is ActionType.RERUN
    assert imported.schedule.actions[2].parameters == {}
    assert [action.parameters for action in imported.schedule.actions[3:5]] == [
        {"signal": "ledger.failed"},
        {"signal": "finance.attention"},
    ]
    assert all(action.on is ActionEvent.FAILURE for action in imported.schedule.actions[3:5])
    assert all(action.action_type is ActionType.SET_SIGNAL for action in imported.schedule.actions[3:5])
    assert imported.schedule.actions[5].on is ActionEvent.SUCCESS
    assert imported.schedule.actions[5].action_type is ActionType.FORCE_DOWNSTREAM
    assert imported.schedule.actions[5].parameters == {"job_id": "settlement_report"}


def test_imports_top_level_manual_job_with_default_binding() -> None:
    imported = import_controlm_json(
        json.dumps(
            {
                "Defaults": {"Application": "Finance"},
                "adhoc_rebuild": {
                    "Type": "Job:Command",
                    "Command": "python /opt/jobs/rebuild.py",
                },
            }
        ),
        context(),
    )[0]

    assert imported.job.launch_spec.target_environment_ref == "finance-default"
    assert imported.schedule is None


@pytest.mark.parametrize(
    ("definition", "message"),
    [
        (
            {"Type": "Job:Command", "Command": "true", "ConnectionProfile": "missing"},
            "unknown ConnectionProfile",
        ),
        (
            {"Type": "Job:Command", "Command": "true", "Cyclic": {"Every": "5m"}},
            "cyclic scheduling requires IntervalTime",
        ),
        (
            {
                "Type": "Job:Command",
                "Command": "true",
                "QuantitativeResources": [
                    {"Resource": "one", "Quantity": 1},
                    {"Resource": "two", "Quantity": 1},
                ],
            },
            "only one quantitative resource",
        ),
        (
            {
                "Type": "Job:Command",
                "Command": "true",
                "When": {"FromTime": "0900"},
                "IfActions": [{"If": "EndedOK", "Do": {"Type": "Action:SetToOK"}}],
            },
            "unsupported IfActions action",
        ),
        (
            {
                "Type": "Job:Command",
                "Command": "true",
                "EventsToWaitFor": [{"Event": "ready", "Date": "PreviousOrderDate"}],
            },
            "event Date PreviousOrderDate is not supported",
        ),
        (
            {
                "Type": "Job:Command",
                "Command": "true",
                "When": {"FromTime": "0900"},
                "EventsToAdd": ["done", "done"],
            },
            "duplicate output event",
        ),
        (
            {
                "Type": "Job:Command",
                "Command": "true",
                "When": {"FromTime": "0900"},
                "IfActions": [{
                    "If": "EndedNotOK",
                    "Do": {"Type": "Action:AddEvents", "Events": []},
                }],
            },
            "Action:AddEvents requires Events",
        ),
        (
            {
                "Type": "Job:Command",
                "Command": "true",
                "When": {"FromTime": "0900"},
                "IfActions": [{
                    "If": "EndedNotOK",
                    "Do": {"Type": "Action:AddEvents", "Events": ["failed", "failed"]},
                }],
            },
            "duplicate conditional output event",
        ),
        (
            {
                "Type": "Job:Command",
                "Command": "true",
                "When": {"FromTime": "0900"},
                "IfActions": [{
                    "If": "EndedOK",
                    "Do": {"Type": "Action:Run", "Folder": "Daily", "Job": "missing"},
                }],
            },
            "Action:Run target job missing is not in the export",
        ),
        (
            {"Type": "Job:Script", "FilePath": "/opt/job.py"},
            "requires File Path and File Name",
        ),
    ],
)
def test_rejects_exports_that_cannot_be_mapped_safely(definition: object, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        import_controlm_json(json.dumps({"job": definition}), context())


def test_rejects_actions_on_manual_job_until_actions_can_persist_without_schedule() -> None:
    document = {
        "manual": {
            "Type": "Job:Command",
            "Command": "true",
            "EventsToAdd": ["manual.done"],
        }
    }

    with pytest.raises(ValueError, match="manually-ordered jobs cannot carry"):
        import_controlm_json(json.dumps(document), context())


def test_rejects_duplicate_job_names_across_folders() -> None:
    document = {
        "First": {"Type": "Folder", "same_job": {"Type": "Job:Command", "Command": "true"}},
        "Second": {"Type": "Folder", "same_job": {"Type": "Job:Command", "Command": "true"}},
    }

    with pytest.raises(ValueError, match="duplicate Control-M job name"):
        import_controlm_json(json.dumps(document), context())


@pytest.mark.parametrize(
    ("action", "message"),
    [
        ({"Type": "Action:Run", "Folder": "Daily"}, "requires Folder and Job"),
        (
            {"Type": "Action:Run", "Folder": "Other", "Job": "target"},
            "target Other/target is not in the export",
        ),
        (
            {"Type": "Action:Run", "Folder": "Daily", "Job": "source"},
            "cannot target its own job",
        ),
        (
            {
                "Type": "Action:Run",
                "Folder": "Daily",
                "Job": "target",
                "Date": "PreviousOrderDate",
            },
            "options are not supported",
        ),
    ],
)
def test_rejects_action_run_that_cannot_be_mapped_safely(
    action: object,
    message: str,
) -> None:
    document = {
        "Daily": {
            "Type": "Folder",
            "source": {
                "Type": "Job:Command",
                "Command": "true",
                "When": {"FromTime": "0900"},
                "IfActions": [{"If": "EndedOK", "Do": action}],
            },
            "target": {"Type": "Job:Command", "Command": "true"},
        }
    }

    with pytest.raises(ValueError, match=message):
        import_controlm_json(json.dumps(document), context())

def test_imports_script_jobs_via_file_path_and_name() -> None:
    imported = import_controlm_json(
        json.dumps({
            "nightly_reconcile": {
                "Type": "Job:Script",
                "File Path": "/opt/finance/scripts",
                "File Name": "reconcile.sh",
                "Description": "Nightly reconcile",
            }
        }),
        context(),
    )

    assert len(imported) == 1
    command = imported[0].job.launch_spec.command
    assert command == ["/bin/sh", "-c", "/opt/finance/scripts reconcile.sh"]
    assert imported[0].schedule is None


def test_imports_embedded_script_as_inline_shell() -> None:
    imported = import_controlm_json(
        json.dumps({
            "cleanup": {
                "Type": "Job:EmbeddedScript",
                "Script": "rm -f /tmp/close/*.lock",
                "When": {"FromTime": "2330"},
            }
        }),
        context(),
    )

    command = imported[0].job.launch_spec.command
    assert command == ["/bin/sh", "-c", "rm -f /tmp/close/*.lock"]
    assert imported[0].schedule is not None
    assert imported[0].schedule.time_trigger.run_times == (time(23, 30),)


def test_cyclic_intervals_map_to_exact_cron_steps() -> None:
    every_five = import_controlm_json(
        json.dumps({
            "poller": {
                "Type": "Job:Command",
                "Command": "/opt/jobs/poll.sh",
                "Cyclic": True,
                "IntervalTime": "5",
            }
        }),
        context(),
    )
    trigger = every_five[0].schedule.time_trigger
    assert trigger.cron == "*/5 * * * *"

    every_two_hours = import_controlm_json(
        json.dumps({
            "sweeper": {
                "Type": "Job:Command",
                "Command": "/opt/jobs/sweep.sh",
                "Cyclic": True,
                "IntervalTime": "120",
            }
        }),
        context(),
    )
    assert every_two_hours[0].schedule.time_trigger.cron == "0 */2 * * *"


@pytest.mark.parametrize(
    ("definition", "message"),
    (
        (
            {"Type": "Job:Command", "Command": "x", "Cyclic": True, "ToTime": "1800"},
            "ToTime windows is not supported",
        ),
        (
            {"Type": "Job:Command", "Command": "x", "Cyclic": True},
            "requires IntervalTime",
        ),
        (
            {
                "Type": "Job:Command",
                "Command": "x",
                "Cyclic": True,
                "IntervalTime": "45",
            },
            "no exact cron step",
        ),
        (
            {
                "Type": "Job:Command",
                "Command": "x",
                "Cyclic": True,
                "IntervalTime": "10",
                "When": {"FromTime": "0800"},
            },
            "cannot be combined with a When window",
        ),
        (
            {"Type": "Job:Script", "File Path": "/opt/scripts"},
            "requires File Path and File Name",
        ),
    ),
)
def test_rejects_unmappable_script_and_cyclic_semantics(
    definition: object, message: str
) -> None:
    with pytest.raises(ValueError, match=message):
        import_controlm_json(json.dumps({"job": definition}), context())


def _fixture(name: str) -> str:
    from pathlib import Path

    return (Path(__file__).parent / "fixtures" / "controlm" / name).read_text()


def test_imports_sample_flow_with_defaults_flows_and_monthdays() -> None:
    imported = import_controlm_json(
        _fixture("depot_nightly_flow.json"), context()
    )

    by_id = {item.job.job_id: item for item in imported}
    assert set(by_id) == {"RefreshStock", "PublishPriceFile"}

    command = by_id["RefreshStock"]
    trigger = command.schedule.time_trigger
    # MonthDays + WeekDays + FromTime compile into one exact cron expression;
    # standard cron ORs day-of-month and day-of-week like Control-M does.
    assert trigger.cron == "30 2 5,15,25 * 0,2,4"
    assert trigger.months == frozenset({3, 6, 9, 12})
    # Defaults.Job mail actions route failure notifications on both jobs.
    assert [
        (action.on.value, action.action_type.value, action.parameters["channel"])
        for action in command.schedule.actions
    ] == [("FAILURE", "NOTIFY", "depot-oncall@example.com")]

    script = by_id["PublishPriceFile"]
    assert script.job.launch_spec.command == ["/bin/sh", "-c", "/opt/depot/scripts publish-prices.sh"]
    assert [
        (dependency.job_id, dependency.condition.value)
        for dependency in script.schedule.dependencies
    ] == [("RefreshStock", "SUCCESS")]


def test_imports_subfolder_sample_and_tolerates_folder_metadata() -> None:
    imported = import_controlm_json(
        _fixture("depot_maintenance_subfolders.json"), context()
    )

    assert [item.job.job_id for item in imported] == ["rotate_spool", "check_label_stock"]
    assert all(item.schedule is None for item in imported)


def test_corrective_flow_on_manual_job_is_rejected_with_guidance() -> None:
    document = json.dumps({
        "SomeFlow": {
            "Type": "Folder",
            "SomeJob1": {
                "Type": "Job:Command",
                "Command": "failme",
                "DoCorrectiveFlowNeeded": {
                    "Type": "If",
                    "CompletionStatus": "NOTOK",
                    "Correction": {"Type": "Run", "Folder": "CorrectiveFlow"},
                },
            },
        },
        "CorrectiveFlow": {
            "Type": "Folder",
            "fix_1": {"Type": "Job:Command", "Command": "echo fix"},
        },
    })

    with pytest.raises(ValueError, match="manually-ordered jobs cannot carry"):
        import_controlm_json(document, context())


def test_corrective_run_maps_to_force_downstream_on_scheduled_job() -> None:
    document = json.dumps({
        "MainFlow": {
            "Type": "Folder",
            "watcher": {
                "Type": "Job:Command",
                "Command": "/opt/run-main.sh",
                "When": {"FromTime": "0500"},
                "OnFailure": {
                    "Type": "If",
                    "CompletionStatus": "NOTOK",
                    "Correction": {"Type": "Run", "Folder": "CorrectiveFlow"},
                },
            },
        },
        "CorrectiveFlow": {
            "Type": "Folder",
            "fix_1": {"Type": "Job:Command", "Command": "echo fix"},
            "FixFlow": {"Type": "Flow", "Sequence": ["fix_1"]},
        },
    })

    imported = import_controlm_json(document, context())
    watcher = next(item for item in imported if item.job.job_id == "watcher")
    # The corrective If maps to a FAILURE force-downstream on the corrective
    # folder's first job; the folder's Flow chains the rest.
    assert [
        (action.on.value, action.action_type.value, action.parameters["job_id"])
        for action in watcher.schedule.actions
    ] == [("FAILURE", "FORCE_DOWNSTREAM", "fix_1")]
