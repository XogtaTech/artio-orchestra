from dataclasses import dataclass
from typing import Mapping

from artio_orchestra_core import secretenv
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
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.project_registry import PostgresProjectRegistry
from artio_orchestra_master.reporting import PostgresReportStore
from artio_orchestra_master.retention import PostgresRetentionMetrics
from artio_orchestra_master.run_requests import PostgresRunRequestStore
from artio_orchestra_master.run_trends import PostgresRunTrendStore
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_master.scheduler_loop import PostgresDispatchLedger
from artio_orchestra_master.scheduler_partitions import PostgresAgentGroupStore, PostgresSchedulerLeases
from artio_orchestra_master.state_store import PostgresSchedulerStateStore


# The variable deployments set for the Master's database. The older name is
# still read so an existing deployment keeps working through the upgrade; it
# dates from when only the registry lived in PostgreSQL.
POSTGRES_DSN_VARIABLE = "ARTIO_ORCHESTRA_POSTGRES_DSN"
LEGACY_POSTGRES_DSN_VARIABLE = "ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN"
# Settings that only ever pointed at SQLite files. They are refused rather
# than ignored: a deployment still setting one expects its state in that file,
# and silently writing it somewhere else would hide the move.
RETIRED_SQLITE_VARIABLES = (
    "ARTIO_ORCHESTRA_STATE_DATABASE",
    "ARTIO_ORCHESTRA_REGISTRY_DATABASE",
    "ARTIO_ORCHESTRA_TREND_DATABASE",
)


def postgres_dsn_from_environment(environment: Mapping[str, str]) -> str:
    """The Master's PostgreSQL DSN, refusing to start without one."""
    retired = [name for name in RETIRED_SQLITE_VARIABLES if environment.get(name, "").strip()]
    if retired:
        raise ValueError(
            "{} no longer configure anything: Orchestra keeps its state only in "
            "PostgreSQL. Remove them and set {}".format(
                ", ".join(retired), POSTGRES_DSN_VARIABLE
            )
        )
    backend = environment.get("ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND", "").strip().lower()
    if backend not in {"", "postgres"}:
        raise ValueError(
            "ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND={} is no longer supported: "
            "PostgreSQL is the only Master storage".format(backend)
        )
    # A DSN carrying a password is a secret: read from NAME_FILE, and from the
    # plain variable only under -allow-env-secrets. One without a password is
    # configuration and is accepted as it is. See artio_orchestra_core.secretenv.
    dsn = secretenv.load(POSTGRES_DSN_VARIABLE, environment, dsn=True)
    legacy = secretenv.load(LEGACY_POSTGRES_DSN_VARIABLE, environment, dsn=True)
    if dsn and legacy and dsn != legacy:
        raise ValueError(
            "{} and {} name different databases; set only {}".format(
                POSTGRES_DSN_VARIABLE, LEGACY_POSTGRES_DSN_VARIABLE, POSTGRES_DSN_VARIABLE
            )
        )
    dsn = dsn or legacy
    if not dsn:
        raise ValueError("{} is required (or {}{}, a file holding it)".format(
            POSTGRES_DSN_VARIABLE, POSTGRES_DSN_VARIABLE, secretenv.FILE_SUFFIX))
    return dsn


@dataclass(frozen=True)
class MasterStorageConfiguration:
    """Builds every Master-owned store against one PostgreSQL database."""

    postgres_dsn: str

    def __post_init__(self) -> None:
        if not self.postgres_dsn.strip():
            raise ValueError("{} is required".format(POSTGRES_DSN_VARIABLE))

    @classmethod
    def from_environment(cls, environment: Mapping[str, str]) -> "MasterStorageConfiguration":
        return cls(postgres_dsn_from_environment(environment))

    def registry(self):
        return PostgresEnvironmentRegistry(self.postgres_dsn)

    def _store(self, postgres_type, *arguments):
        return postgres_type(*arguments, self.postgres_dsn)

    def schedules(self, registry):
        return self._store(PostgresScheduleStore, registry)

    def projects(self):
        return self._store(PostgresProjectRegistry)

    def datasets(self):
        return self._store(PostgresDatasetRegistry)

    def evidence(self):
        return self._store(PostgresEvidenceStore)

    def states(self):
        return self._store(PostgresSchedulerStateStore)

    def dispatch_ledger(self):
        return self._store(PostgresDispatchLedger)

    def dispatch_outbox(self):
        return self._store(PostgresDispatchOutbox)

    def run_requests(self):
        return self._store(PostgresRunRequestStore)

    def audits(self):
        return self._store(PostgresAuditStore)

    def calendars(self):
        return self._store(PostgresCalendarStore)

    def actions(self):
        return self._store(PostgresActionExecutionStore)

    def notifications(self):
        return self._store(PostgresNotificationOutbox)

    def heartbeats(self):
        return self._store(PostgresHeartbeatStore)

    def retention_metrics(self):
        return self._store(PostgresRetentionMetrics)

    def scheduler_leases(self):
        return self._store(PostgresSchedulerLeases)

    def agent_groups(self):
        return self._store(PostgresAgentGroupStore)

    def consumer_retries(self):
        return self._store(PostgresConsumerRetryStore)

    def run_trends(self):
        return self._store(PostgresRunTrendStore)

    def reports(self):
        return self._store(PostgresReportStore)

    def workload_meter(self):
        return self._store(PostgresWorkloadMeter)

    def evidence_archive(self):
        return self._store(PostgresEvidenceArchiveLedger)
