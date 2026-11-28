from pathlib import Path

import pytest

from artio_orchestra_master.registry import EnvironmentKind, EnvironmentRegistry, TargetEnvironment
from artio_orchestra_master.schedule_store import SQLiteScheduleStore
from artio_orchestra_migration.autosys import AutoSysImportContext, import_jil
from artio_orchestra_migration.controlm import (
    ControlMEnvironmentBinding,
    ControlMImportContext,
    import_controlm_json,
)
from artio_orchestra_migration.tidal import (
    TidalEnvironmentBinding,
    TidalImportContext,
    import_tidal_json,
)

FIXTURES = Path(__file__).with_name("fixtures")
PROJECT = "finance"
ENVIRONMENT = "migration-target"


def autosys(document: str):
    return import_jil(
        document,
        AutoSysImportContext(
            project_id=PROJECT,
            tenant_id="xogta",
            target_environment_ref=ENVIRONMENT,
            image="registry.example/migration-shell:1",
            child_airflow_ref="finance-child",
            environment_name="production",
            time_zone="America/New_York",
            runtime_identity_ref="irsa:finance",
            alarm_channel="finance-ops",
        ),
    )


def controlm(document: str):
    binding = ControlMEnvironmentBinding(
        target_environment_ref=ENVIRONMENT,
        image="registry.example/migration-shell:1",
        runtime_identity_ref="irsa:finance",
    )
    return import_controlm_json(
        document,
        ControlMImportContext(
            project_id=PROJECT,
            tenant_id="xogta",
            child_airflow_ref="finance-child",
            environment_name="production",
            default_binding=binding,
            connection_profiles={"finance-prod": binding},
            time_zone="America/New_York",
        ),
    )


def tidal(document: str):
    binding = TidalEnvironmentBinding(
        target_environment_ref=ENVIRONMENT,
        image="registry.example/migration-shell:1",
        runtime_identity_ref="irsa:finance",
    )
    return import_tidal_json(
        document,
        TidalImportContext(
            project_id=PROJECT,
            tenant_id="xogta",
            child_airflow_ref="finance-child",
            environment_name="production",
            default_binding=binding,
            agent_lists={"finance-agents": binding},
            time_zone="America/New_York",
        ),
    )


CASES = (
    ("autosys", "finance_close.jil", autosys, 5, 3),
    ("controlm", "finance_close.json", controlm, 2, 1),
    ("tidal", "finance_close.json", tidal, 3, 1),
)


@pytest.mark.parametrize(
    ("source", "fixture_name", "importer", "job_count", "schedule_count"),
    CASES,
    ids=[case[0] for case in CASES],
)
def test_vendor_export_survives_canonical_registry_round_trip(
    tmp_path: Path,
    source: str,
    fixture_name: str,
    importer,
    job_count: int,
    schedule_count: int,
) -> None:
    document = (FIXTURES / source / fixture_name).read_text(encoding="utf-8")
    imported = importer(document)
    assert len(imported) == job_count
    assert sum(item.schedule is not None for item in imported) == schedule_count

    registry_path = tmp_path / "{}-registry.db".format(source)
    schedule_path = tmp_path / "{}-schedules.db".format(source)
    registry = EnvironmentRegistry(registry_path)
    registry.register(
        TargetEnvironment(
            environment_id=ENVIRONMENT,
            name="Migration target",
            kind=EnvironmentKind.K8S_CLUSTER,
            project_id=PROJECT,
            region="us-east-1",
            runtime_identity_ref="irsa:finance",
            serving_agents=("finance-agent",),
        )
    )
    _register_in_dependency_order(registry, tuple(item.job for item in imported))
    store = SQLiteScheduleStore(registry, schedule_path)
    for item in imported:
        if item.schedule is not None:
            store.register(item.schedule)
    store.close()
    registry.close()

    reopened_registry = EnvironmentRegistry(registry_path)
    reopened_store = SQLiteScheduleStore(reopened_registry, schedule_path)
    try:
        for item in imported:
            assert reopened_registry.get_job(PROJECT, item.job.job_id) == item.job
            if item.schedule is not None:
                assert reopened_store.get(PROJECT, item.job.job_id) == item.schedule
        assert len(reopened_store.scheduled_jobs()) == schedule_count
    finally:
        reopened_store.close()
        reopened_registry.close()


def _register_in_dependency_order(registry: EnvironmentRegistry, jobs) -> None:
    pending = {job.job_id: job for job in jobs}
    registered = set()
    while pending:
        ready = [
            job_id
            for job_id, job in pending.items()
            if set(job.dependencies) <= registered
        ]
        if not ready:
            raise AssertionError("corpus contains unresolved or cyclic job dependencies")
        for job_id in sorted(ready):
            registry.register_job(pending.pop(job_id))
            registered.add(job_id)