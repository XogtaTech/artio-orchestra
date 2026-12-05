import psycopg

from artio_orchestra_master.actions import PostgresActionExecutionStore
from artio_orchestra_master.audit import PostgresAuditStore
from artio_orchestra_master.calendar_store import PostgresCalendarStore
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.postgres_migrations import COMPONENT_VERSIONS
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.run_requests import PostgresRunRequestStore
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_master.scheduler_loop import PostgresDispatchLedger
from artio_orchestra_master.state_store import PostgresSchedulerStateStore


def test_all_master_stores_register_versions_in_shared_database(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    stores = [
        registry,
        PostgresScheduleStore(registry, postgres_dsn),
        PostgresDispatchLedger(postgres_dsn),
        PostgresSchedulerStateStore(postgres_dsn),
        PostgresAuditStore(postgres_dsn),
        PostgresCalendarStore(postgres_dsn),
        PostgresActionExecutionStore(postgres_dsn),
        PostgresRunRequestStore(postgres_dsn),
        PostgresNotificationOutbox(postgres_dsn),
    ]

    with psycopg.connect(postgres_dsn) as connection:
        versions = dict(connection.execute(
            "SELECT component, version FROM artio_orchestra_schema_versions ORDER BY component"
        ).fetchall())
    expected = (
        "audit", "calendars", "dispatch-ledger", "notifications", "post-run-actions",
        "registry", "run-requests", "scheduler-state", "schedules",
    )
    assert versions == {component: COMPONENT_VERSIONS[component] for component in expected}
    assert versions["registry"] == 2
    assert versions["scheduler-state"] == 4
    for store in stores:
        store.close()
