from dataclasses import replace
from datetime import datetime, time, timedelta, timezone

import pytest

from artio_orchestra_calendar import CalendarRegistry
from artio_orchestra_core import ActionEvent, ActionType, DependencyCondition, DependencyLogic, OutcomeStatus, RuntimeType
from artio_orchestra_master import MasterScheduler, SchedulerState
from artio_orchestra_migration.autosys import AutoSysImportContext, import_jil


def context() -> AutoSysImportContext:
    return AutoSysImportContext(
        project_id="finance",
        tenant_id="xogta",
        target_environment_ref="finance-prod",
        image="registry.example/artio-orchestra-shell:1",
        child_airflow_ref="finance-child",
        environment_name="production",
        time_zone="America/New_York",
        runtime_identity_ref="irsa:finance",
    )


def test_imports_command_schedule_dependencies_and_guards() -> None:
    imported = import_jil(
        """
        # Finance close
        insert_job: daily_ledger job_type: c
        description: "Daily ledger"
        command: /opt/jobs/ledger.sh --close
        date_conditions: 1
        start_times: "09:30, 17:00"
        days_of_week: mo,tu,we,th,fr
        run_calendar: us_business_days
        condition: s(extract_ledger) & d(load_rates)
        box_name: daily_close
        n_retrys: 3
        term_run_time: 45
        """,
        context(),
    )[0]

    assert imported.job.job_id == "daily_ledger"
    assert imported.job.name == "Daily ledger"
    assert imported.job.launch_spec.runtime_type is RuntimeType.SHELL
    assert imported.job.launch_spec.command == [
        "/bin/sh",
        "-c",
        "/opt/jobs/ledger.sh --close",
    ]
    assert imported.job.launch_spec.runtime_identity_ref == "irsa:finance"
    assert imported.job.dependencies == (
        "extract_ledger",
        "load_rates",
        "daily_close",
    )
    assert imported.job.timeout_seconds == 2700
    assert imported.job.recovery_policy.restart is True
    assert "n_retrys is 3" in imported.warnings[0] and "once" in imported.warnings[0]
    assert imported.schedule is not None
    assert imported.schedule.group_id == "daily_close"
    assert imported.schedule.dependency_logic is DependencyLogic.ALL
    assert [item.condition for item in imported.schedule.dependencies] == [
        DependencyCondition.SUCCESS,
        DependencyCondition.DONE,
        DependencyCondition.STARTED,
    ]
    assert imported.schedule.time_trigger is not None
    assert imported.schedule.time_trigger.run_times == (time(9, 30), time(17, 0))
    assert imported.schedule.time_trigger.days_of_week == frozenset({0, 1, 2, 3, 4})
    assert imported.schedule.time_trigger.business_calendar_id == "us_business_days"


def test_imports_file_watch_and_any_failure_condition() -> None:
    imported = import_jil(
        """
        insert_job: load_arrivals job_type: cmd
        command: /opt/jobs/load.sh
        date_conditions: 0
        start_times: "12:00"
        watch_file: /landing/ledger.ready
        watch_file_min_size: 128
        condition: f(primary_load) | f(backup_load)
        """,
        context(),
    )[0]

    assert imported.job.enabled is True
    assert imported.schedule is not None
    assert imported.schedule.time_trigger is None
    assert imported.schedule.dependency_logic is DependencyLogic.ANY
    assert imported.schedule.local_trigger_details == {
        "watch_path": "/landing/ledger.ready",
        "event": "arrival",
        "min_size": "128",
    }


def test_imports_lookback_exit_code_and_failure_alarm() -> None:
    imported = import_jil(
        """
        insert_job: reconcile job_type: c
        command: /opt/jobs/reconcile.sh
        condition: s(load_ledger, 04.30) & exitcode(validate_ledger) = 4
        alarm_if_fail: 1
        """,
        replace(context(), alarm_channel="finance-ops"),
    )[0]

    assert imported.schedule is not None
    success, exit_code = imported.schedule.dependencies
    assert success.condition is DependencyCondition.SUCCESS
    assert success.lookback_seconds == 4 * 3600 + 30 * 60
    assert exit_code.condition is DependencyCondition.DONE
    assert exit_code.exit_codes == [4]
    assert imported.schedule.actions[0].on is ActionEvent.FAILURE
    assert imported.schedule.actions[0].action_type is ActionType.NOTIFY
    assert imported.schedule.actions[0].parameters == {"channel": "finance-ops"}

    now = datetime(2026, 7, 29, 12, tzinfo=timezone.utc)
    scheduler = MasterScheduler(CalendarRegistry(), object())
    ready = SchedulerState(
        outcomes={
            ("finance", "load_ledger"): OutcomeStatus.SUCCESS,
            ("finance", "validate_ledger"): OutcomeStatus.FAILED,
        },
        outcome_times={("finance", "load_ledger"): now - timedelta(hours=4)},
        exit_codes={("finance", "validate_ledger"): 4},
    )

    assert scheduler.evaluate(imported.schedule, now, ready).ready is True
    expired = replace(
        ready,
        outcome_times={("finance", "load_ledger"): now - timedelta(hours=5)},
    )
    assert scheduler.evaluate(imported.schedule, now, expired).reasons == (
        "dependencies-not-ready",
    )


def test_imports_multiple_manual_jobs_without_schedules() -> None:
    imported = import_jil(
        """
        insert_job: first_job job_type: c
        command: echo first

        insert_job: second_job job_type: command
        command: echo second
        date_conditions: 0
        """,
        context(),
    )

    assert [item.job.job_id for item in imported] == ["first_job", "second_job"]
    assert [item.schedule for item in imported] == [None, None]


@pytest.mark.parametrize(
    ("jil", "message"),
    [
        # Boxes import as arrival... no-op containers now; a bare box with no
        # schedule attributes imports as an unscheduled manual job instead.
        ("insert_job: missing job_type: c", "command is required"),
        (
            "insert_job: nested job_type: c\ncommand: true\ncondition: s(a) & (d(b) | f(c))",
            "mixed condition logic",
        ),
        (
            "insert_job: implicit job_type: c\ncommand: true\ncondition: s(a) d(b)",
            "explicit operators",
        ),
        (
            "insert_job: calendar job_type: c\ncommand: true\nrun_calendar: business",
            "requires start_times",
        ),
        (
            "insert_job: weekday job_type: c\ncommand: true\nstart_times: 09:00\ndays_of_week: someday",
            "unsupported day of week",
        ),
        (
            "insert_job: lookback job_type: c\ncommand: true\ncondition: s(upstream, 01.60)",
            "invalid dependency lookback",
        ),
    ],
)
def test_rejects_jil_that_cannot_be_mapped_safely(jil: str, message: str) -> None:
    with pytest.raises(ValueError, match=message):
        import_jil(jil, context())

def test_imports_file_watcher_jobs_as_arrival_triggered_noops() -> None:
    imported = import_jil(
        """
        insert_job: watch_ledger_drop job_type: f
        description: "Ledger file arrival"
        watch_file: /data/inbound/ledger.csv
        watch_file_min_size: 1024
        condition: s(daily_ledger)
        """,
        context(),
    )[0]

    job = imported.job
    # The watcher itself runs a no-op command; its meaning is the trigger.
    assert job.launch_spec.command == ["/bin/sh", "-c", ":"]
    schedule = imported.schedule
    assert schedule is not None
    assert schedule.time_trigger is None
    assert schedule.local_trigger_details == {
        "watch_path": "/data/inbound/ledger.csv",
        "event": "arrival",
        "min_size": "1024",
    }


def test_rejects_file_watcher_without_watch_file() -> None:
    with pytest.raises(ValueError, match="watch_file is required"):
        import_jil(
            """
            insert_job: broken_watcher job_type: f
            description: "No path"
            """,
            context(),
        )


def test_still_rejects_unknown_job_types() -> None:
    with pytest.raises(ValueError, match="unsupported AutoSys job_type"):
        import_jil(
            """
            insert_job: mystery job_type: x
            command: /bin/true
            """,
            context(),
        )


REAL_WORLD_FIXTURE = (
    __import__("pathlib").Path(__file__).parent
    / "fixtures"
    / "autosys"
    / "warehouse_nightly.jil"
)


def _realworld_context() -> "AutoSysImportContext":
    return AutoSysImportContext(
        project_id="finance",
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        target_environment_ref="prod-eks",
        image="registry.example/shell:1",
        alarm_channel="ops",
    )


def test_realworld_dump_imports_boxes_conditions_and_alarms() -> None:
    # The fixture's four unmappable conditions (two notrunning gates, two
    # nested mixed-logic expressions) are stripped; everything else in the
    # dump must import. Their rejection is asserted separately below.
    document = "\n".join(
        line
        for line in REAL_WORLD_FIXTURE.read_text().splitlines()
        if not (
            line.strip().lower().startswith("condition:")
            and ("notrunning(" in line.lower() or " or " in line.lower())
        )
    )
    imported = import_jil(document, _realworld_context())

    assert len(imported) == 28
    scheduled = [item for item in imported if item.schedule is not None]
    assert len(scheduled) == 28
    noops = [
        item
        for item in imported
        if item.job.launch_spec.command == ["/bin/sh", "-c", ":"]
    ]
    assert len(noops) == 7  # five box containers and two file watchers
    conditions = sum(len(item.schedule.dependencies) for item in scheduled)
    assert conditions == 36
    time_triggers = sum(1 for item in scheduled if item.schedule.time_trigger)
    assert time_triggers == 6
    notifies = sum(
        1
        for item in scheduled
        for action in item.schedule.actions
        if action.action_type.value == "NOTIFY"
    )
    assert notifies == 27


def test_realworld_dump_rejects_notrunning_with_actionable_message() -> None:
    # Strip the fixture's own unmappable conditions so the appended job's
    # rejection is the one under test.
    document = "\n".join(
        line
        for line in REAL_WORLD_FIXTURE.read_text().splitlines()
        if not (
            line.strip().lower().startswith("condition:")
            and ("notrunning(" in line.lower() or " or " in line.lower())
        )
    ) + (
        "\ninsert_job: mutual job_type: c\n"
        "command: /bin/true\n"
        "condition: notrunning(other_stream_job)\n"
    )

    with pytest.raises(ValueError, match=r"notrunning\(other_stream_job\) has no exact equivalent"):
        import_jil(document, _realworld_context())


def test_realworld_dump_rejects_nested_mixed_condition_logic() -> None:
    document = "\n".join(
        line
        for line in REAL_WORLD_FIXTURE.read_text().splitlines()
        if "notrunning(" not in line.lower()
    ) + (
        "\ninsert_job: nested job_type: c\n"
        "command: /bin/true\n"
        "condition: s(a) and (s(b) or s(c))\n"
    )

    with pytest.raises(ValueError, match="mixed condition logic is not supported"):
        import_jil(document, _realworld_context())
