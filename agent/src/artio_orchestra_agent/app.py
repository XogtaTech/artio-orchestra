from __future__ import annotations

import os
import logging
import signal
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Mapping, Optional

from artio_orchestra_core import ContractCodec, Ed25519BundleSigner
from artio_orchestra_core.health import mark_ready
from artio_orchestra_kafka import (
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    KafkaBus,
    KafkaClientConfig,
    SQLiteConsumerRetryStore,
)

from artio_orchestra_agent.consumer import WorkConsumer
from artio_orchestra_agent.cancellation import CancellationConsumer
from artio_orchestra_agent.drivers import (
    DriverRegistry,
    InterruptibleLocalCommandDriver,
)
from artio_orchestra_agent.execution_store import SQLiteExecutionStore
from artio_orchestra_agent.heartbeat import ChildHeartbeatReporter
from artio_orchestra_agent.reporter import OutcomeReporter
from artio_orchestra_agent.governance import GovernanceEvidenceCollector
from artio_orchestra_agent.runtime_credentials import RuntimeCredentialSessionFactory
from artio_orchestra_core.observability import configure_json_logging


def _bus_for(settings: AgentSettings):
    """Build the configured Master/Child transport (kafka or postgres bus)."""
    if settings.transport == "postgres":
        from artio_orchestra_kafka.postgres_bus import PostgresBus

        return PostgresBus(
            settings.bus_database,
            lease_seconds=int(os.environ.get("ARTIO_ORCHESTRA_BUS_LEASE_SECONDS", "300")),
        )
    return KafkaBus.from_config(settings.kafka)


def _shared_database(settings: AgentSettings) -> Optional[str]:
    """The shared per-agent database DSN in postgres transport mode."""
    return settings.journal_database or (
        settings.bus_database if settings.transport == "postgres" else None
    )


def _execution_store_for(settings: AgentSettings):
    """Build the execution journal backend.

    Postgres transport implies a shared journal: every replica of the agent
    observes the same run identity and remote handles, so replicas can
    compete for work and fail over for each other. SQLite keeps the
    single-replica local contract.
    """
    dsn = _shared_database(settings)
    if dsn:
        from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore

        return PostgresExecutionStore(dsn)
    return SQLiteExecutionStore(settings.state_database)


def _retry_store_for(settings: AgentSettings):
    """Shared retry history in postgres mode; replica-local SQLite otherwise."""
    dsn = _shared_database(settings)
    if dsn:
        from artio_orchestra_kafka.postgres_retry import PostgresConsumerRetryStore

        return PostgresConsumerRetryStore(dsn)
    return SQLiteConsumerRetryStore(settings.state_database)


def _result_store_for(settings: AgentSettings):
    """Shared synchronous-invocation results in postgres mode."""
    dsn = _shared_database(settings)
    if dsn:
        from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore

        return PostgresManagedResultStore(dsn)
    from artio_orchestra_agent.managed_results import SQLiteManagedResultStore

    return SQLiteManagedResultStore(settings.state_database)


@dataclass(frozen=True)
class AgentSettings:
    agent_id: str
    tenant_id: str
    project_id: str
    child_airflow_ref: str
    repository_root: Path
    kafka: Optional[KafkaClientConfig]
    heartbeat_seconds: float = 30.0
    transport: str = "kafka"
    bus_database: Optional[str] = None
    journal_database: Optional[str] = None
    airflow_version: str = "3.2.2"
    executor: str = "KubernetesExecutor"
    triggerer_enabled: bool = True
    generic_dag_version: str = "1.0.0"
    state_database: Path = Path("/var/lib/artio-orchestra/agent.db")
    consumer_retry: ConsumerRetrySettings = ConsumerRetrySettings()
    retention_days: int = 30
    retention_purge_interval_seconds: float = 3600.0
    retention_batch_size: int = 1000
    governance_signing_key: Optional[Path] = None
    governance_signing_key_id: Optional[str] = None
    managed_runtimes: tuple = ()
    log_directory: Optional[Path] = None

    @classmethod
    def from_environment(cls, environment: Optional[Mapping[str, str]] = None) -> "AgentSettings":
        values = environment if environment is not None else os.environ

        def required(name: str) -> str:
            value = values.get(name, "").strip()
            if not value:
                raise ValueError("{} is required".format(name))
            return value

        agent_id = required("ARTIO_ORCHESTRA_AGENT_ID")
        heartbeat_seconds = float(values.get("ARTIO_ORCHESTRA_HEARTBEAT_SECONDS", "30"))
        if heartbeat_seconds <= 0:
            raise ValueError("ARTIO_ORCHESTRA_HEARTBEAT_SECONDS must be positive")
        transport = values.get("ARTIO_ORCHESTRA_TRANSPORT", "kafka").strip().lower()
        if transport not in {"kafka", "postgres"}:
            raise ValueError("ARTIO_ORCHESTRA_TRANSPORT must be kafka or postgres")
        if transport == "postgres":
            bus_database = required("ARTIO_ORCHESTRA_BUS_DATABASE")
            kafka_config = None
        else:
            bus_database = None
            kafka_config = KafkaClientConfig(
                bootstrap_servers=required("ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS"),
                sasl_username=required("ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME"),
                sasl_password=required("ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD"),
                ssl_ca_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION"),
                ssl_certificate_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_CERTIFICATE_LOCATION"),
                ssl_key_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_KEY_LOCATION"),
                client_id=agent_id,
            )
        retention_days = int(values.get("ARTIO_ORCHESTRA_RETENTION_DAYS", "30"))
        retention_interval = float(values.get("ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS", "3600"))
        retention_batch_size = int(values.get("ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE", "1000"))
        if retention_days < 1 or retention_interval <= 0 or retention_batch_size < 1:
            raise ValueError("retention settings must be positive")
        raw_triggerer = values.get("ARTIO_ORCHESTRA_AIRFLOW_TRIGGERER_ENABLED", "true").strip().lower()
        if raw_triggerer not in {"true", "false"}:
            raise ValueError("ARTIO_ORCHESTRA_AIRFLOW_TRIGGERER_ENABLED must be true or false")
        managed_runtimes = tuple(
            item.strip().lower()
            for item in values.get("ARTIO_ORCHESTRA_MANAGED_RUNTIMES", "").split(",")
            if item.strip()
        )
        return cls(
            agent_id=agent_id,
            tenant_id=required("ARTIO_ORCHESTRA_TENANT_ID"),
            project_id=required("ARTIO_ORCHESTRA_PROJECT_ID"),
            child_airflow_ref=required("ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF"),
            repository_root=Path(required("ARTIO_ORCHESTRA_REPOSITORY_ROOT")),
            kafka=kafka_config,
            heartbeat_seconds=heartbeat_seconds,
            transport=transport,
            bus_database=bus_database,
            journal_database=(
                values["ARTIO_ORCHESTRA_JOURNAL_DATABASE"].strip()
                if values.get("ARTIO_ORCHESTRA_JOURNAL_DATABASE", "").strip()
                else None
            ),
            airflow_version=values.get("ARTIO_ORCHESTRA_AIRFLOW_VERSION", "3.2.2").strip() or "3.2.2",
            executor=values.get("ARTIO_ORCHESTRA_AIRFLOW_EXECUTOR", "KubernetesExecutor").strip() or "KubernetesExecutor",
            triggerer_enabled=raw_triggerer == "true",
            generic_dag_version=values.get("ARTIO_ORCHESTRA_GENERIC_DAG_VERSION", "1.0.0").strip() or "1.0.0",
            state_database=Path(values.get("ARTIO_ORCHESTRA_STATE_DATABASE", "/var/lib/artio-orchestra/agent.db")),
            consumer_retry=ConsumerRetrySettings(
                max_attempts=int(values.get("ARTIO_ORCHESTRA_CONSUMER_RETRY_MAX_ATTEMPTS", "5")),
                base_backoff_seconds=float(values.get("ARTIO_ORCHESTRA_CONSUMER_RETRY_BASE_SECONDS", "2")),
                max_backoff_seconds=float(values.get("ARTIO_ORCHESTRA_CONSUMER_RETRY_MAX_SECONDS", "300")),
            ),
            retention_days=retention_days,
            retention_purge_interval_seconds=retention_interval,
            retention_batch_size=retention_batch_size,
            governance_signing_key=(
                Path(values["ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY"])
                if values.get("ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY", "").strip()
                else None
            ),
            governance_signing_key_id=(
                values.get("ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY_ID", "").strip()
                or agent_id
            ),
            managed_runtimes=managed_runtimes,
            log_directory=(
                Path(values["ARTIO_ORCHESTRA_AGENT_LOG_DIRECTORY"])
                if values.get("ARTIO_ORCHESTRA_AGENT_LOG_DIRECTORY", "").strip()
                else None
            ),
        )


class AgentApplication:
    def __init__(
        self,
        settings: AgentSettings,
        bus: Optional[Any] = None,
        consumer: Optional[Any] = None,
        heartbeat_reporter: Optional[Any] = None,
        monotonic_clock: Optional[Any] = None,
        credential_sessions: Optional[RuntimeCredentialSessionFactory] = None,
        execution_store: Optional[SQLiteExecutionStore] = None,
        cancellation_consumer: Optional[Any] = None,
        governance_uri_publisher: Optional[Any] = None,
        governance_signer: Optional[Any] = None,
        ready_file: Path = Path("/tmp/artio-orchestra-ready"),
    ) -> None:
        self._settings = settings
        self._bus = bus or _bus_for(settings)
        self._owned_closeables = []
        if consumer is None:
            if governance_signer is None and settings.governance_signing_key is not None:
                governance_signer = Ed25519BundleSigner.from_pem(
                    settings.governance_signing_key_id or settings.agent_id,
                    settings.governance_signing_key.read_bytes(),
                )
            retry_store = _retry_store_for(settings)
            self._owned_closeables.append(retry_store)
            retries = ConsumerRetryCoordinator(retry_store, settings.consumer_retry)
            if execution_store is None:
                execution_store = _execution_store_for(settings)
                self._owned_closeables.append(execution_store)
            codec = ContractCodec(settings.repository_root)

            local_driver = InterruptibleLocalCommandDriver(
                log_directory=settings.log_directory
            )
            driver = local_driver
            if settings.managed_runtimes:
                from artio_orchestra_agent.managed_wiring import build_managed_clients
                from artio_orchestra_agent.remote_drivers import ManagedServiceDriver

                result_store = _result_store_for(settings)
                self._owned_closeables.append(result_store)
                managed_driver = ManagedServiceDriver(
                    build_managed_clients(
                        settings.managed_runtimes,
                        result_store=result_store,
                    ),
                    execution_store=execution_store,
                )
                registry = DriverRegistry.with_local_driver(local_driver)
                registry.register(managed_driver.runtime_types, managed_driver)
                driver = registry
            reporter = OutcomeReporter(
                settings.agent_id,
                self._bus,
                codec,
                governance=GovernanceEvidenceCollector(
                    uri_publisher=governance_uri_publisher,
                    signer=governance_signer,
                ),
                tenant_id=settings.tenant_id,
            )
            consumer = WorkConsumer(
                agent_id=settings.agent_id,
                tenant_id=settings.tenant_id,
                project_id=settings.project_id,
                bus=self._bus,
                codec=codec,
                driver=driver,
                reporter=reporter,
                credential_sessions=credential_sessions,
                execution_store=execution_store,
                retry_coordinator=retries,
            )
            cancellation_consumer = cancellation_consumer or CancellationConsumer(
                settings.agent_id,
                settings.tenant_id,
                settings.project_id,
                self._bus,
                codec,
                consumer,
                retry_coordinator=retries,
            )
            heartbeat_reporter = heartbeat_reporter or ChildHeartbeatReporter(
                settings.agent_id,
                settings.tenant_id,
                settings.project_id,
                settings.child_airflow_ref,
                self._bus,
                codec,
                airflow_version=settings.airflow_version,
                executor=settings.executor,
                triggerer_enabled=settings.triggerer_enabled,
                generic_dag_version=settings.generic_dag_version,
            )
        self._consumer = consumer
        self._cancellation_consumer = cancellation_consumer
        self._heartbeat_reporter = heartbeat_reporter
        self._execution_store = execution_store
        self._monotonic_clock = monotonic_clock or time.monotonic
        self._next_heartbeat = 0.0
        self._next_retention = datetime.now(timezone.utc)
        self._ready_file = ready_file
        self._running = True

    def stop(self, signum=None, frame=None) -> None:
        self._running = False

    def run(self) -> None:
        while self._running:
            current = self._monotonic_clock()
            if self._heartbeat_reporter is not None and current >= self._next_heartbeat:
                self._heartbeat_reporter.publish()
                self._next_heartbeat = current + self._settings.heartbeat_seconds
            if self._cancellation_consumer is not None:
                self._cancellation_consumer.process_once()
            self._consumer.process_once()
            now = datetime.now(timezone.utc)
            if self._execution_store is not None and now >= self._next_retention:
                self._execution_store.purge_completed(
                    now - timedelta(days=self._settings.retention_days),
                    self._settings.retention_batch_size,
                )
                self._next_retention = now + timedelta(
                    seconds=self._settings.retention_purge_interval_seconds
                )
            mark_ready(self._ready_file)

    def close(self) -> None:
        for closeable in self._owned_closeables:
            closeable.close()
        self._bus.close()


def main() -> None:
    # The Agent's own account of what it does: JSON lines to stdout, like
    # the Master's. Without it a held dispatch was indistinguishable from a
    # stuck one.
    if os.environ.get("ARTIO_ORCHESTRA_JSON_LOGGING", "").lower() in ("1", "true", "yes"):
        configure_json_logging("artio_orchestra_agent", logging.INFO)
    else:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    application = AgentApplication(AgentSettings.from_environment())
    signal.signal(signal.SIGTERM, application.stop)
    signal.signal(signal.SIGINT, application.stop)
    try:
        application.run()
    finally:
        application.close()
