from threading import RLock

from artio_orchestra_master.actions import SQLiteActionExecutionStore
from artio_orchestra_master.audit import SQLiteAuditStore
from artio_orchestra_master.calendar_store import SQLiteCalendarStore
from artio_orchestra_master.dispatch_outbox import SQLiteDispatchOutbox
from artio_orchestra_master.evidence_archive import SQLiteEvidenceArchiveLedger
from artio_orchestra_master.dataset_registry import SQLiteDatasetRegistry
from artio_orchestra_master.evidence_store import SQLiteEvidenceStore
from artio_orchestra_master.heartbeats import SQLiteHeartbeatStore
from artio_orchestra_master.metering import SQLiteWorkloadMeter
from artio_orchestra_master.notifications import SQLiteNotificationOutbox
from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component
from artio_orchestra_master.project_registry import SQLiteProjectRegistry
from artio_orchestra_master.reporting import SQLiteReportStore
from artio_orchestra_master.retention import SQLiteRetentionMetrics
from artio_orchestra_master.run_requests import SQLiteRunRequestStore
from artio_orchestra_master.run_trends import SQLiteRunTrendStore
from artio_orchestra_master.schedule_store import SQLiteScheduleStore
from artio_orchestra_master.scheduler_loop import SQLiteDispatchLedger, SQLiteSchedulerLeaderLease
from artio_orchestra_master.state_store import SQLiteSchedulerStateStore
from artio_orchestra_kafka import SQLiteConsumerRetryStore


class _PostgresStore:
    def _initialize_postgres(self, dsn: str, component: str) -> None:
        migrate_postgres_component(dsn, component)
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()


class PostgresScheduleStore(_PostgresStore, SQLiteScheduleStore):
    def __init__(self, registry, dsn: str) -> None:
        self._registry = registry
        self._initialize_postgres(dsn, "schedules")


class PostgresProjectRegistry(_PostgresStore, SQLiteProjectRegistry):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "projects")


class PostgresDatasetRegistry(_PostgresStore, SQLiteDatasetRegistry):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "dataset-registry")


class PostgresEvidenceStore(_PostgresStore, SQLiteEvidenceStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "governance-evidence")


class PostgresDispatchLedger(_PostgresStore, SQLiteDispatchLedger):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "dispatch-ledger")


class PostgresSchedulerStateStore(_PostgresStore, SQLiteSchedulerStateStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "scheduler-state")


class PostgresDispatchOutbox(_PostgresStore, SQLiteDispatchOutbox):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "dispatch-outbox")


class PostgresRunRequestStore(_PostgresStore, SQLiteRunRequestStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "run-requests")


class PostgresAuditStore(_PostgresStore, SQLiteAuditStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "audit")


class PostgresCalendarStore(_PostgresStore, SQLiteCalendarStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "calendars")


class PostgresActionExecutionStore(_PostgresStore, SQLiteActionExecutionStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "post-run-actions")


class PostgresNotificationOutbox(_PostgresStore, SQLiteNotificationOutbox):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "notifications")


class PostgresHeartbeatStore(_PostgresStore, SQLiteHeartbeatStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "child_heartbeats")


class PostgresRetentionMetrics(_PostgresStore, SQLiteRetentionMetrics):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "retention-metrics")


class PostgresSchedulerLeaderLease(_PostgresStore, SQLiteSchedulerLeaderLease):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "scheduler-leader")


class PostgresConsumerRetryStore(_PostgresStore, SQLiteConsumerRetryStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "consumer-retries")


class PostgresRunTrendStore(_PostgresStore, SQLiteRunTrendStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "run-trends")


class PostgresReportStore(_PostgresStore, SQLiteReportStore):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "reports")


class PostgresWorkloadMeter(_PostgresStore, SQLiteWorkloadMeter):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "workload-meter")


class PostgresEvidenceArchiveLedger(_PostgresStore, SQLiteEvidenceArchiveLedger):
    def __init__(self, dsn: str) -> None:
        self._initialize_postgres(dsn, "evidence-archive")
