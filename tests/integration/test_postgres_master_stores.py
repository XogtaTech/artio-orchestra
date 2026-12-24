import os
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component
from artio_orchestra_master.actions import PostgresActionExecutionStore
from artio_orchestra_master.audit import PostgresAuditStore
from artio_orchestra_master.calendar_store import PostgresCalendarStore
from artio_orchestra_master.consumer_retries import PostgresConsumerRetryStore
from artio_orchestra_master.dataset_registry import PostgresDatasetRegistry
from artio_orchestra_master.dispatch_outbox import PostgresDispatchOutbox
from artio_orchestra_master.evidence_archive import PostgresEvidenceArchiveLedger
from artio_orchestra_master.evidence_store import PostgresEvidenceStore
from artio_orchestra_master.heartbeats import PostgresHeartbeatStore
from artio_orchestra_master.metering import PostgresWorkloadMeter
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.reporting import PostgresReportStore
from artio_orchestra_master.retention import PostgresRetentionMetrics
from artio_orchestra_master.run_requests import PostgresRunRequestStore
from artio_orchestra_master.run_trends import PostgresRunTrendStore
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_master.scheduler_loop import PostgresDispatchLedger
from artio_orchestra_master.scheduler_partitions import PostgresAgentGroupStore, PostgresSchedulerLeases
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from artio_orchestra_master.retention import RetentionReport
from artio_orchestra_master.storage import MasterStorageConfiguration


DSN = os.environ.get("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARTIO_ORCHESTRA_TEST_POSTGRES_DSN is not configured")


@pytest.fixture(autouse=True)
def clean_master_tables() -> None:
    from artio_orchestra_master.postgres_migrations import migrate_postgres

    migrate_postgres(DSN)
    tables = (
        "schedules", "scheduler_dispatches", "scheduler_cursors",
        "scheduler_events", "scheduler_outcome_messages", "scheduler_job_outcomes",
        "scheduler_signals", "scheduler_resources", "scheduler_resource_reservations",
        "scheduler_runs", "dispatch_outbox", "run_requests",
        "operator_audit_records", "operator_audit_chains", "operator_audit_checkpoints",
        "business_calendars", "governance_signed_bundles",
        "post_run_action_executions", "post_run_action_reruns",
        "notification_outbox", "child_heartbeats", "retention_metrics",
        "scheduler_leader_lease", "scheduler_replicas", "scheduler_event_consumptions",
        "agent_group_members", "agent_groups", "consumer_retries", "job_dependencies", "job_definitions",
        "governed_ocds_profiles", "governed_dataset_versions", "governed_datasets", "delegation_grants",
        "governance_openlineage_events", "governance_evidence_events", "governance_artifacts",
        "environment_agents", "target_environments",
        "run_trend_events", "report_definitions", "workload_allowances", "metered_workloads",
        "evidence_archive_segments", "chain_head_anchors", "project_anchor_blocks",
    )
    with psycopg.connect(DSN) as connection:
        # nosemgrep: python.lang.security.audit.formatted-sql-query.formatted-sql-query, python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- test fixture against a throwaway test database; identifiers are composed with psycopg.sql or are constant table names
        connection.execute("TRUNCATE {} CASCADE".format(", ".join(tables)))


def test_postgres_factory_constructs_every_process_owned_store() -> None:
    configuration = MasterStorageConfiguration(DSN)
    registry = configuration.registry()
    stores = (
        configuration.datasets(),
        configuration.evidence(),
        configuration.schedules(registry),
        configuration.states(),
        configuration.dispatch_ledger(),
        configuration.dispatch_outbox(),
        configuration.run_requests(),
        configuration.audits(),
        configuration.calendars(),
        configuration.actions(),
        configuration.notifications(),
        configuration.heartbeats(),
        configuration.retention_metrics(),
        configuration.scheduler_leases(),
        configuration.consumer_retries(),
        configuration.run_trends(),
        configuration.reports(),
        configuration.workload_meter(),
        configuration.evidence_archive(),
        configuration.agent_groups(),
    )

    assert isinstance(stores[0], PostgresDatasetRegistry)
    assert isinstance(stores[1], PostgresEvidenceStore)
    assert isinstance(stores[2], PostgresScheduleStore)
    assert isinstance(stores[3], PostgresSchedulerStateStore)
    assert isinstance(stores[4], PostgresDispatchLedger)
    assert isinstance(stores[5], PostgresDispatchOutbox)
    assert isinstance(stores[6], PostgresRunRequestStore)
    assert isinstance(stores[7], PostgresAuditStore)
    assert isinstance(stores[8], PostgresCalendarStore)
    assert isinstance(stores[9], PostgresActionExecutionStore)
    assert isinstance(stores[10], PostgresNotificationOutbox)
    assert isinstance(stores[11], PostgresHeartbeatStore)
    assert isinstance(stores[12], PostgresRetentionMetrics)
    assert isinstance(stores[13], PostgresSchedulerLeases)
    assert isinstance(stores[14], PostgresConsumerRetryStore)
    assert isinstance(stores[15], PostgresRunTrendStore)
    assert isinstance(stores[16], PostgresReportStore)
    assert isinstance(stores[17], PostgresWorkloadMeter)
    assert isinstance(stores[18], PostgresEvidenceArchiveLedger)
    assert isinstance(stores[19], PostgresAgentGroupStore)

    for store in stores:
        store.close()
    registry.close()


def test_bare_postgres_connection_read_leaves_backend_idle() -> None:
    connection = PostgresConnection(DSN)
    try:
        backend_pid = connection.execute("SELECT pg_backend_pid()").fetchone()[0]
        with psycopg.connect(DSN, autocommit=True) as observer:
            state = observer.execute(
                "SELECT state FROM pg_stat_activity WHERE pid = %s", (backend_pid,)
            ).fetchone()[0]

        assert state == "idle"
    finally:
        connection.close()


def test_current_component_migration_does_not_wait_on_table_readers() -> None:
    with psycopg.connect(DSN) as blocker:
        blocker.execute("LOCK TABLE schedules IN ACCESS SHARE MODE")

        migrate_postgres_component(
            DSN,
            "schedules",
            connection_factory=lambda dsn: psycopg.connect(
                dsn, options="-c statement_timeout=500"
            ),
        )


def test_postgres_evidence_store_round_trips_openlineage_events() -> None:
    store = PostgresEvidenceStore(DSN)
    event = {
        "eventTime": "2026-08-01T12:00:00Z",
        "eventType": "START",
        "run": {"runId": "019535d9-3df7-4a3d-8d2e-95c62f3cbe1a", "facets": {}},
        "job": {"namespace": "urn:xogta:job:xogta:finance", "name": "customer", "facets": {}},
        "inputs": [],
        "outputs": [],
        "producer": "https://xogtatech.com/openlineage/parq/0.1.0",
        "schemaURL": "https://openlineage.io/spec/2-0-2/OpenLineage.json",
    }
    try:
        assert store.append_openlineage_event("finance", event) == event
        assert store.append_openlineage_event("finance", event) == event
        assert store.list_openlineage_events(
            "finance", run_id=event["run"]["runId"]
        ) == [event]
    finally:
        store.close()


def test_postgres_claims_and_leases_are_atomic_across_connections() -> None:
    now = datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc)
    first_ledger = PostgresDispatchLedger(DSN)
    second_ledger = PostgresDispatchLedger(DSN)
    first_leader = PostgresSchedulerLeases(DSN)
    second_leader = PostgresSchedulerLeases(DSN)
    first_actions = PostgresActionExecutionStore(DSN)
    second_actions = PostgresActionExecutionStore(DSN)

    assert first_ledger.claim("finance", "daily", now)
    assert not second_ledger.claim("finance", "daily", now)
    assert first_leader.balance("scheduler-a", now, ["fallback"], 60).coordinator
    assert not second_leader.balance("scheduler-b", now + timedelta(seconds=30), ["fallback"], 60).coordinator
    assert second_leader.balance("scheduler-b", now + timedelta(seconds=61), ["fallback"], 60).coordinator
    assert first_actions.claim("finance", "correlation", 0)
    first_actions.complete("finance", "correlation", 0)
    assert not second_actions.claim("finance", "correlation", 0)

    for store in (
        first_ledger, second_ledger, first_leader, second_leader,
        first_actions, second_actions,
    ):
        store.close()


def test_postgres_resource_claim_and_retention_paths() -> None:
    now = datetime.now(timezone.utc)
    first_state = PostgresSchedulerStateStore(DSN)
    second_state = PostgresSchedulerStateStore(DSN)
    audits = PostgresAuditStore(DSN)
    metrics = PostgresRetentionMetrics(DSN)

    first_state.set_resource_capacity("finance", "warehouse", 1)
    assert first_state.claim_resource("warehouse", 1, "first", "finance", "extract")
    assert not second_state.claim_resource("warehouse", 1, "second", "finance", "load")
    audits.record("request", "operator", "finance", "POST", "/runs", 202)
    assert audits.purge_before(now + timedelta(days=1)) == 1
    metrics.record(RetentionReport({"audit": 1}), now)
    assert "artio_orchestra_retention_rows_purged_total 1" in metrics.prometheus()

    for store in (first_state, second_state, audits, metrics):
        store.close()