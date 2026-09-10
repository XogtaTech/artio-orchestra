from dataclasses import dataclass
from pathlib import Path
from typing import Mapping, Optional

from raaga_master.postgres_registry import PostgresEnvironmentRegistry
from raaga_master.postgres_stores import (
    PostgresActionExecutionStore,
    PostgresAuditStore,
    PostgresCalendarStore,
    PostgresConsumerRetryStore,
    PostgresDatasetRegistry,
    PostgresProjectRegistry,
    PostgresEvidenceStore,
    PostgresDispatchLedger,
    PostgresDispatchOutbox,
    PostgresHeartbeatStore,
    PostgresNotificationOutbox,
    PostgresRetentionMetrics,
    PostgresRunRequestStore,
    PostgresScheduleStore,
    PostgresSchedulerLeaderLease,
    PostgresSchedulerStateStore,
)
from raaga_master.registry import EnvironmentRegistry


@dataclass(frozen=True)
class MasterStorageConfiguration:
    """Authoritative backend selection for Master-owned persistence.

    ``split`` keeps only the registry in PostgreSQL. ``postgres`` places every
    process-owned Master store in PostgreSQL.
    """

    backend: str
    state_database: Path
    registry_postgres_dsn: Optional[str] = None

    def __post_init__(self) -> None:
        if self.backend not in {"sqlite", "split", "postgres"}:
            raise ValueError("Master storage backend must be sqlite, split, or postgres")
        if self.backend in {"split", "postgres"} and not self.registry_postgres_dsn:
            raise ValueError(
                "RAAGA_REGISTRY_POSTGRES_DSN is required for {} storage".format(
                    self.backend
                )
            )
        if self.backend == "sqlite" and self.registry_postgres_dsn:
            raise ValueError(
                "RAAGA_REGISTRY_POSTGRES_DSN requires split or postgres storage"
            )

    @classmethod
    def from_environment(
        cls, environment: Mapping[str, str], state_database: Path
    ) -> "MasterStorageConfiguration":
        dsn = environment.get("RAAGA_REGISTRY_POSTGRES_DSN", "").strip() or None
        requested = environment.get("RAAGA_MASTER_STORAGE_BACKEND", "").strip().lower()
        backend = requested or ("split" if dsn else "sqlite")
        if backend not in {"sqlite", "split", "postgres"}:
            raise ValueError(
                "RAAGA_MASTER_STORAGE_BACKEND must be sqlite, split, or postgres"
            )
        if backend == "postgres":
            if not dsn:
                raise ValueError(
                    "RAAGA_REGISTRY_POSTGRES_DSN is required for postgres storage"
                )
        if backend == "split" and not dsn:
            raise ValueError(
                "RAAGA_REGISTRY_POSTGRES_DSN is required for split storage"
            )
        if backend == "sqlite" and dsn:
            raise ValueError(
                "RAAGA_REGISTRY_POSTGRES_DSN requires split storage until the Master migration is complete"
            )
        return cls(backend, state_database, dsn)

    @property
    def uses_postgres_registry(self) -> bool:
        return self.backend in {"split", "postgres"}

    @property
    def uses_postgres_stores(self) -> bool:
        return self.backend == "postgres"

    def registry(self):
        if self.uses_postgres_registry:
            return PostgresEnvironmentRegistry(self.registry_postgres_dsn or "")
        return EnvironmentRegistry(self.state_database)

    def _store(self, postgres_type, sqlite_type, *arguments):
        if self.uses_postgres_stores:
            return postgres_type(*arguments, self.registry_postgres_dsn or "")
        return sqlite_type(*arguments, self.state_database)

    def schedules(self, registry):
        from raaga_master.schedule_store import SQLiteScheduleStore
        return self._store(PostgresScheduleStore, SQLiteScheduleStore, registry)

    def projects(self):
        from raaga_master.project_registry import SQLiteProjectRegistry
        return self._store(PostgresProjectRegistry, SQLiteProjectRegistry)

    def datasets(self):
        from raaga_master.dataset_registry import SQLiteDatasetRegistry
        return self._store(PostgresDatasetRegistry, SQLiteDatasetRegistry)

    def evidence(self):
        from raaga_master.evidence_store import SQLiteEvidenceStore
        return self._store(PostgresEvidenceStore, SQLiteEvidenceStore)

    def states(self):
        from raaga_master.state_store import SQLiteSchedulerStateStore
        return self._store(PostgresSchedulerStateStore, SQLiteSchedulerStateStore)

    def dispatch_ledger(self):
        from raaga_master.scheduler_loop import SQLiteDispatchLedger
        return self._store(PostgresDispatchLedger, SQLiteDispatchLedger)

    def dispatch_outbox(self):
        from raaga_master.dispatch_outbox import SQLiteDispatchOutbox
        return self._store(PostgresDispatchOutbox, SQLiteDispatchOutbox)

    def run_requests(self):
        from raaga_master.run_requests import SQLiteRunRequestStore
        return self._store(PostgresRunRequestStore, SQLiteRunRequestStore)

    def audits(self):
        from raaga_master.audit import SQLiteAuditStore
        return self._store(PostgresAuditStore, SQLiteAuditStore)

    def calendars(self):
        from raaga_master.calendar_store import SQLiteCalendarStore
        return self._store(PostgresCalendarStore, SQLiteCalendarStore)

    def actions(self):
        from raaga_master.actions import SQLiteActionExecutionStore
        return self._store(PostgresActionExecutionStore, SQLiteActionExecutionStore)

    def notifications(self):
        from raaga_master.notifications import SQLiteNotificationOutbox
        return self._store(PostgresNotificationOutbox, SQLiteNotificationOutbox)

    def heartbeats(self):
        from raaga_master.heartbeats import SQLiteHeartbeatStore
        return self._store(PostgresHeartbeatStore, SQLiteHeartbeatStore)

    def retention_metrics(self):
        from raaga_master.retention import SQLiteRetentionMetrics
        return self._store(PostgresRetentionMetrics, SQLiteRetentionMetrics)

    def scheduler_leader(self):
        from raaga_master.scheduler_loop import SQLiteSchedulerLeaderLease
        return self._store(PostgresSchedulerLeaderLease, SQLiteSchedulerLeaderLease)

    def consumer_retries(self):
        from raaga_kafka import SQLiteConsumerRetryStore
        return self._store(PostgresConsumerRetryStore, SQLiteConsumerRetryStore)
