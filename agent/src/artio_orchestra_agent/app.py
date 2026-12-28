from __future__ import annotations

import argparse
import os
import logging
import signal
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from typing import Any, Mapping, Optional, Sequence, Tuple

from artio_orchestra_core import ContractCodec, Ed25519BundleSigner, secretenv
from artio_orchestra_core.health import mark_ready
from artio_orchestra_core.retention import BACKLOG_INTERVAL_SECONDS, drain
from artio_orchestra_kafka import (
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    KafkaBus,
    KafkaClientConfig,
)
from artio_orchestra_kafka.kafka_bus import TopicNotAvailable
from artio_orchestra_kafka.outage import BrokerUnavailable, is_outage
from artio_orchestra_kafka.postgres_retry import PostgresConsumerRetryStore

from artio_orchestra_agent.consumer import WorkConsumer
from artio_orchestra_agent.cancellation import CancellationConsumer
from artio_orchestra_agent.drivers import (
    DriverRegistry,
    InterruptibleLocalCommandDriver,
)
from artio_orchestra_agent.execution_lease import ExecutionLease
from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
from artio_orchestra_agent.heartbeat import ChildHeartbeatReporter
from artio_orchestra_agent.reporter import OutcomeReporter
from artio_orchestra_agent.governance import GovernanceEvidenceCollector, GovernanceHandoffManager
from artio_orchestra_agent import isolation as local_isolation
from artio_orchestra_agent.runtime_credentials import (
    CloudCredentialSessionFactory,
    CompositeCredentialSessionFactory,
    ExchangeDisabledSessionFactory,
    UNCONFIGURED_VERIFIER,
    PostgresTokenReplayCache,
    RuntimeCredentialSessionFactory,
    WorkloadTokenSessionFactory,
    WorkloadTokenVerifier,
)
from artio_orchestra_identity import EndpointPolicy, IdentityExchanger
from artio_orchestra_identity.own_link import EgressProxy, egress_proxy, warn_egress_proxy
from artio_orchestra_core.observability import configure_json_logging


LOGGER = logging.getLogger("artio_orchestra_agent.app")

_STOPPED = "the Agent was told to stop and ended the job"

#: How long an Agent that has been told to stop waits for its local jobs.
STOP_LIMIT_SECONDS = 600.0
#: How long after the limit it goes on trying to report them. What stops the
#: Agent from outside must allow the limit, 10 seconds to end the jobs, and this.
REPORT_SECONDS = 30.0
#: How long an Agent with no job in hand waits for a database or a broker that
#: does not answer before it ends, and is started again.
IDLE_OUTAGE_SECONDS = 600.0
#: How often it says that it still waits.
OUTAGE_REMINDER_SECONDS = 600.0
#: The longest it waits before it asks again.
OUTAGE_RETRY_SECONDS = 15.0
#: How long Kafka tries a message before the Agent looks after its jobs again.
KAFKA_DELIVERY_SECONDS = 20


@dataclass
class _Outage:
    since: float
    began_at: datetime
    reason: str
    retry_seconds: float = 0.5
    #: Up to when the watches have been told that nobody looked.
    counted: float = 0.0
    said_at: float = 0.0


def local_driver_for(
    log_directory: Optional[Path],
    private_directory: Optional[Path],
    credential_directory: Optional[Path],
    environment: Optional[Mapping[str, str]] = None,
) -> InterruptibleLocalCommandDriver:
    """The LOCAL_POD driver, with what its jobs may see of this Agent decided
    once, here (artio_orchestra_agent.isolation): the per-run sandbox where
    the host allows one, otherwise jobs one at a time, warned about loudly.

    Every directory the Agent makes for a run (credentials, workload tokens,
    governance hand-off) is made under a private root, and the job log
    directory is one too: an isolated job sees only its own entries there.

    The process that builds this driver is made non-dumpable first, so no
    job it starts, isolated or not, can read its /proc/<pid> files."""
    local_isolation.protect_agent_process()
    private = local_isolation.ensure_private_directory(
        Path(private_directory) if private_directory else local_isolation.default_private_directory()
    )
    isolation = local_isolation.detect(
        private_roots=(private, credential_directory, log_directory), environment=environment,
    )
    local_isolation.warn(isolation)
    governance_spool = local_isolation.ensure_private_directory(private / "governance")
    return InterruptibleLocalCommandDriver(
        governance=GovernanceHandoffManager(governance_spool),
        log_directory=log_directory,
        isolation=isolation,
    )


def _bus_for(settings: AgentSettings):
    """Build the configured Master/Child transport (kafka or postgres bus)."""
    if settings.transport == "postgres":
        from artio_orchestra_kafka.postgres_bus import PostgresBus

        return PostgresBus(
            settings.bus_database,
            lease_seconds=int(os.environ.get("ARTIO_ORCHESTRA_BUS_LEASE_SECONDS", "300")),
        )
    return KafkaBus.from_config(settings.kafka)


def _execution_store_for(settings: AgentSettings):
    """The execution journal, shared by every replica of the agent.

    Every replica observes the same run identity and remote handles, so
    replicas can compete for work and fail over for each other.
    """
    return PostgresExecutionStore(settings.journal_database)


def _retry_store_for(settings: AgentSettings):
    return PostgresConsumerRetryStore(settings.journal_database)


def _result_store_for(settings: AgentSettings):
    """Synchronous-invocation results, shared like the journal."""
    return PostgresManagedResultStore(settings.journal_database)


@dataclass(frozen=True)
class AgentSettings:
    agent_id: str
    tenant_id: str
    project_id: str
    child_airflow_ref: str
    repository_root: Path
    kafka: Optional[KafkaClientConfig]
    heartbeat_seconds: float = 30.0
    # The PostgreSQL DSN that holds the execution journal, retry history and
    # managed-runtime results. AgentSettings.from_environment always sets it.
    journal_database: str = ""
    transport: str = "kafka"
    bus_database: Optional[str] = None
    airflow_version: str = "3.2.2"
    executor: str = "KubernetesExecutor"
    triggerer_enabled: bool = True
    generic_dag_version: str = "1.0.0"
    consumer_retry: ConsumerRetrySettings = ConsumerRetrySettings()
    retention_days: int = 30
    retention_purge_interval_seconds: float = 3600.0
    retention_batch_size: int = 1000
    governance_signing_key: Optional[Path] = None
    governance_signing_key_id: Optional[str] = None
    managed_runtimes: tuple = ()
    log_directory: Optional[Path] = None
    # Where the Agent makes each run's private directories (credentials,
    # workload tokens, governance hand-off) when no other is configured.
    local_private_directory: Optional[Path] = None
    # Native cloud credential exchange (docs/design/identity-exchange.md).
    identity_exchange: bool = False
    identity_exchange_directory: Optional[Path] = None
    identity_exchange_allowed_endpoints: tuple = ()
    identity_exchange_token_files: tuple = ()
    # The Master's identity issuer, which the Agent verifies every
    # oidc-exchange:jwt: handle against before it reads, delivers or logs it.
    identity_issuer_url: Optional[str] = None
    identity_issuer_public_keys: Optional[Path] = None
    # The site's egress proxy (HTTPS_PROXY, HTTP_PROXY, NO_PROXY), honoured, warned about at
    # startup and recorded on each run; a malformed value stops startup.
    egress_proxy: Optional[EgressProxy] = None
    stop_limit_seconds: float = STOP_LIMIT_SECONDS
    # How long after this process stops without a word another takes its jobs for lost.
    execution_lease_seconds: float = 60.0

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
        stop_limit_seconds = float(values.get("ARTIO_ORCHESTRA_STOP_LIMIT_SECONDS", "").strip() or STOP_LIMIT_SECONDS)
        if not 0 <= stop_limit_seconds < float("inf"):
            raise ValueError("ARTIO_ORCHESTRA_STOP_LIMIT_SECONDS must be 0 or more")
        execution_lease_seconds = float(values.get("ARTIO_ORCHESTRA_EXECUTION_LEASE_SECONDS", "").strip() or 60)
        if not 1 <= execution_lease_seconds <= 3600:
            raise ValueError("ARTIO_ORCHESTRA_EXECUTION_LEASE_SECONDS must be from 1 to 3600")
        if heartbeat_seconds <= 0:
            raise ValueError("ARTIO_ORCHESTRA_HEARTBEAT_SECONDS must be positive")
        transport = values.get("ARTIO_ORCHESTRA_TRANSPORT", "kafka").strip().lower()
        if transport not in {"kafka", "postgres"}:
            raise ValueError("ARTIO_ORCHESTRA_TRANSPORT must be kafka or postgres")
        if transport == "postgres":
            bus_database = secretenv.require("ARTIO_ORCHESTRA_BUS_DATABASE", values, dsn=True)
            kafka_config = None
        else:
            bus_database = None
            kafka_config = KafkaClientConfig(
                bootstrap_servers=required("ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS"),
                sasl_username=required("ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME"),
                sasl_password=secretenv.require("ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD", values),
                ssl_ca_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION"),
                ssl_certificate_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_CERTIFICATE_LOCATION"),
                ssl_key_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_KEY_LOCATION"),
                client_id=agent_id,
                delivery_timeout_seconds=KAFKA_DELIVERY_SECONDS,
            )
        # On the postgres transport the bus database also serves as the
        # journal unless a separate one is named; on Kafka there is no
        # database at all without one, and the Agent refuses to start.
        journal_database = (
            secretenv.load("ARTIO_ORCHESTRA_JOURNAL_DATABASE", values, dsn=True) or bus_database or ""
        )
        if not journal_database:
            raise ValueError(
                "ARTIO_ORCHESTRA_JOURNAL_DATABASE is required: the Agent keeps its "
                "execution journal in PostgreSQL"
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
        raw_exchange = values.get("ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED", "false").strip().lower()
        if raw_exchange not in {"true", "false"}:
            raise ValueError("ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ENABLED must be true or false")

        issuer_url = values.get("ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL", "").strip()
        issuer_keys = values.get("ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE", "").strip()
        if bool(issuer_url) != bool(issuer_keys):
            raise ValueError(
                "the Agent verifies identity tokens with both ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL "
                "and ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE; set both or neither"
            )

        def listed(name: str) -> tuple:
            return tuple(
                item.strip() for item in values.get(name, "").replace(" ", ",").split(",") if item.strip()
            )
        return cls(
            agent_id=agent_id,
            tenant_id=required("ARTIO_ORCHESTRA_TENANT_ID"),
            project_id=required("ARTIO_ORCHESTRA_PROJECT_ID"),
            child_airflow_ref=required("ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF"),
            repository_root=Path(required("ARTIO_ORCHESTRA_REPOSITORY_ROOT")),
            kafka=kafka_config,
            heartbeat_seconds=heartbeat_seconds,
            stop_limit_seconds=stop_limit_seconds,
            execution_lease_seconds=execution_lease_seconds,
            transport=transport,
            bus_database=bus_database,
            journal_database=journal_database,
            airflow_version=values.get("ARTIO_ORCHESTRA_AIRFLOW_VERSION", "3.2.2").strip() or "3.2.2",
            executor=values.get("ARTIO_ORCHESTRA_AIRFLOW_EXECUTOR", "KubernetesExecutor").strip() or "KubernetesExecutor",
            triggerer_enabled=raw_triggerer == "true",
            generic_dag_version=values.get("ARTIO_ORCHESTRA_GENERIC_DAG_VERSION", "1.0.0").strip() or "1.0.0",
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
            identity_exchange=raw_exchange == "true",
            identity_exchange_directory=(
                Path(values["ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_DIRECTORY"])
                if values.get("ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_DIRECTORY", "").strip()
                else None
            ),
            identity_exchange_allowed_endpoints=listed("ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_ALLOWED_ENDPOINTS"),
            identity_exchange_token_files=listed("ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_TOKEN_FILES"),
            identity_issuer_url=issuer_url or None,
            identity_issuer_public_keys=Path(issuer_keys) if issuer_keys else None,
            egress_proxy=egress_proxy(values),
            local_private_directory=(
                Path(values[local_isolation.PRIVATE_DIRECTORY_VARIABLE])
                if values.get(local_isolation.PRIVATE_DIRECTORY_VARIABLE, "").strip()
                else None
            ),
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
        execution_store: Optional[PostgresExecutionStore] = None,
        cancellation_consumer: Optional[Any] = None,
        governance_uri_publisher: Optional[Any] = None,
        governance_signer: Optional[Any] = None,
        ready_file: Path = Path("/tmp/artio-orchestra-ready"),  # nosec B108 -- FP: readiness heartbeat in the container-private /tmp (an emptyDir in the chart); it holds a timestamp only and is written with mkstemp + os.replace
    ) -> None:
        self._settings = settings
        if settings.egress_proxy is not None:
            warn_egress_proxy(settings.egress_proxy, "the Agent (and the jobs that inherit its environment)")
        self._bus = bus or _bus_for(settings)
        self._owned_closeables = []
        self._stop_requested = threading.Event()
        retry_store = result_store = None
        if consumer is None:
            # First, so the isolation verdict (and a refusal under
            # ARTIO_ORCHESTRA_LOCAL_ISOLATION=required) comes before anything
            # connects anywhere.
            local_driver = local_driver_for(
                settings.log_directory, settings.local_private_directory,
                settings.identity_exchange_directory,
            )
            private_directory = (
                settings.local_private_directory or local_isolation.default_private_directory()
            )
            credential_directory = settings.identity_exchange_directory or local_isolation.ensure_private_directory(
                Path(private_directory) / "credentials")
            if settings.identity_exchange:
                # Built before anything else so a bad endpoint list or key
                # file stops the Agent at startup, not at a run.
                verifier = self._token_verifier(settings)
                credential_sessions = CompositeCredentialSessionFactory(
                    # First: it claims only artio-vault tokens, which are
                    # delivered to the run rather than exchanged with a cloud.
                    WorkloadTokenSessionFactory(root=credential_directory, verifier=verifier),
                    CloudCredentialSessionFactory(
                        IdentityExchanger(
                            endpoint_policy=EndpointPolicy(settings.identity_exchange_allowed_endpoints),
                            token_files=settings.identity_exchange_token_files,
                        ),
                        root=credential_directory,
                        verifier=verifier,
                    ),
                    credential_sessions,
                )
            else:
                credential_sessions = CompositeCredentialSessionFactory(
                    ExchangeDisabledSessionFactory(), credential_sessions
                )
            if governance_signer is None and settings.governance_signing_key is not None:
                governance_signer = Ed25519BundleSigner.from_pem(
                    settings.governance_signing_key_id or settings.agent_id,
                    settings.governance_signing_key.read_bytes(),
                )
            retry_store = _retry_store_for(settings)
            self._owned_closeables.append(retry_store)
            retries = ConsumerRetryCoordinator(
                retry_store, settings.consumer_retry, sleeper=self._stop_requested.wait)
            if execution_store is None:
                execution_store = _execution_store_for(settings)
                self._owned_closeables.append(execution_store)
            lease = ExecutionLease(settings.journal_database, settings.execution_lease_seconds).start()
            self._owned_closeables.append(lease)
            codec = ContractCodec(settings.repository_root)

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
                egress_proxy=settings.egress_proxy.redacted if settings.egress_proxy else None,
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
                lease=lease,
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
        # Consumer retries and managed results are this Agent's own stores, so
        # they are purged only when it built them.
        arrivals = consumer.watch_arrivals if isinstance(consumer, WorkConsumer) else None
        self._purged_stores = {
            name: store
            for name, store in (
                ("agent_executions", execution_store),
                ("agent_consumer_retries", retry_store),
                ("agent_managed_results", result_store),
                ("agent_watch_arrivals", arrivals),
            )
            if store is not None
        }
        self._monotonic_clock = monotonic_clock or time.monotonic
        self._next_heartbeat = 0.0
        self._next_retention = datetime.now(timezone.utc)
        self._ready_file = ready_file
        self._running = True
        self._outage: Optional[_Outage] = None
        # Since when, and why, it takes no work: what the heartbeats say.
        self._no_work: Optional[Tuple[datetime, str]] = None
        self._round_began = 0.0
        # When the local jobs are ended if they have not ended by themselves.
        self._stop_at: Optional[float] = None

    def _token_verifier(self, settings: AgentSettings):
        """What every oidc-exchange:jwt: handle is verified with: the issuer's
        public keys, this Agent's id and a replay cache in the journal that
        every replica shares. Without the keys every such handle is refused,
        and the Agent says so now rather than at the first run."""
        if settings.identity_issuer_public_keys is None:
            LOGGER.warning(
                "identity exchange is enabled but ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL and "
                "ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE are not set: every run "
                "dispatched with an Orchestra-signed identity token will be refused, because "
                "the Agent cannot verify it"
            )
            return UNCONFIGURED_VERIFIER
        replay = PostgresTokenReplayCache(settings.journal_database)
        self._owned_closeables.append(replay)
        return WorkloadTokenVerifier.from_files(
            settings.identity_issuer_url, settings.identity_issuer_public_keys, settings.agent_id, replay,
        )

    def stop(self, signum=None, frame=None) -> None:
        """Take no new work and end once the local jobs have; they have until
        the limit. Asked a second time, end them now."""
        limit = self._settings.stop_limit_seconds if self._stop_at is None else 0.0
        self._stop_at = self._monotonic_clock() + limit
        self._running = False
        self._stop_requested.set()
        if isinstance(self._consumer, WorkConsumer):
            self._consumer.stop_taking()

    def run(self) -> None:
        try:
            while self._running:
                try:
                    self._round()
                except Exception as error:
                    if not is_outage(error) or not isinstance(self._consumer, WorkConsumer):
                        raise
                    self._pause(error)
        except Exception as error:
            # Of this process's own, such as its database: another will start,
            # and could not say how the jobs that run here end.
            LOGGER.error("the Agent stops: %s", type(error).__name__)
            self._see_jobs_out("it stops because of an error ({}) and waits for its jobs".format(type(error).__name__))
            raise
        self._see_jobs_out("it was told to stop and waits for its jobs")

    def _pause(self, error: Exception) -> None:
        """Wait for a database or a broker that does not answer.

        Nothing is taken and nothing started; the local jobs run on, and what
        becomes of them is kept until it can be reported. Another process
        could do no more: it would find the same, and not know these jobs.
        """
        consumer, now = self._consumer, self._monotonic_clock()
        reason = "{} does not answer ({})".format(
            "the message broker" if isinstance(error, BrokerUnavailable) else "the database", type(error).__name__)
        if self._outage is None:
            self._outage = _Outage(
                now, datetime.now(timezone.utc), reason, counted=self._round_began, said_at=now)
            self._next_heartbeat = 0.0
            LOGGER.warning("paused: %s; no work is taken or started, and %d dispatch(es) are in hand",
                           reason, consumer.in_hand())
        outage = self._outage
        outage.reason = reason
        self._no_work = (outage.began_at, reason)
        if now - outage.said_at >= OUTAGE_REMINDER_SECONDS:
            outage.said_at = now
            LOGGER.error(
                "still paused after %.0f minutes: %s. Look whether it runs and can be reached from here, and whether "
                "this Agent's address, name and password for it are still right. A changed password file is read "
                "again; for any other change, restart the Agent", (now - outage.since) / 60, reason)
        outage.retry_seconds = min(OUTAGE_RETRY_SECONDS, outage.retry_seconds * 2)
        if not consumer.in_hand() and now - outage.since >= IDLE_OUTAGE_SECONDS:
            raise error
        until = now + outage.retry_seconds
        while self._running and self._monotonic_clock() < until:
            consumer.tend()
            if not self._bus_is_away(error):
                try:
                    self._send_heartbeat()
                except Exception as also:  # noqa: BLE001 - the next round says so
                    LOGGER.debug("no heartbeat while paused: %s", type(also).__name__)
            # The process lives, and to end it would end its jobs.
            mark_ready(self._ready_file)
            self._stop_requested.wait(min(0.5, outage.retry_seconds))

    def _bus_is_away(self, error: Exception) -> bool:
        return isinstance(error, BrokerUnavailable) or (
            self._settings.transport == "postgres" and self._settings.bus_database == self._settings.journal_database)

    def _round(self) -> None:
        now = self._round_began = self._monotonic_clock()
        if self._outage is not None:
            away, self._outage.counted = now - self._outage.counted, now
            self._consumer.resume(away)
        self._send_heartbeat()
        self._take_cancellation()
        self._consumer.process_once()
        now = datetime.now(timezone.utc)
        if self._purged_stores and now >= self._next_retention:
            interval = self._settings.retention_purge_interval_seconds
            if self._purge_journal(now):
                interval = min(BACKLOG_INTERVAL_SECONDS, interval)
            self._next_retention = now + timedelta(seconds=interval)
        mark_ready(self._ready_file)
        if self._outage is not None:
            LOGGER.warning("goes on after %.0fs: %s no longer", self._monotonic_clock() - self._outage.since,
                           self._outage.reason.partition(" (")[0].replace("does not answer", "is away"))
            self._outage = self._no_work = None
            self._next_heartbeat = 0.0

    def _send_heartbeat(self) -> None:
        current = self._monotonic_clock()
        if self._heartbeat_reporter is not None and current >= self._next_heartbeat:
            try:
                self._heartbeat_reporter.publish(**({} if self._no_work is None else {
                    "paused_since": self._no_work[0], "paused_reason": self._no_work[1]}))
            except TopicNotAvailable as error:
                # An Agent started beside its cluster; the next one will do.
                LOGGER.warning("heartbeat not sent: %s", error)
            self._next_heartbeat = current + self._settings.heartbeat_seconds

    def _take_cancellation(self) -> None:
        if self._cancellation_consumer is not None:
            self._cancellation_consumer.process_once()

    def _see_jobs_out(self, reason: str) -> None:
        """Wait for the local jobs and report them, before this process ends.

        Whoever has their dispatches next could not: a job is reported by the
        process that started it, or a person has to look what became of it.
        Meanwhile the Agent sends its heartbeats, takes cancellations and
        leaves new dispatches where they are. Without a stop asked for there
        is no limit: nobody waits, and the jobs are well.

        A result that cannot be stored or published, because the database or
        the broker does not answer, is tried again for as long as the jobs
        would have been waited for: what is left of the limit, or the limit
        from now when no stop was asked for.
        """
        consumer = self._consumer
        if not isinstance(consumer, WorkConsumer):
            return
        consumer.stop_taking()
        self._no_work = (datetime.now(timezone.utc), reason)
        self._next_heartbeat = 0.0
        jobs = consumer.local_jobs()
        if jobs:
            LOGGER.info("no new work is taken; waiting for %d local job(s) to end%s", len(jobs), (
                "" if self._stop_at is None else ", at most {:g}s".format(self._stop_at - self._monotonic_clock())))
        ended_at = None
        while consumer.local_jobs() or consumer.unreported():
            now = self._monotonic_clock()
            over = self._stop_at is not None and now >= self._stop_at
            if not consumer.local_jobs() and ended_at is None:
                ended_at = now
            until = self._stop_at
            if until is None and ended_at is not None:
                until = ended_at + self._settings.stop_limit_seconds
            if until is not None and now >= until + REPORT_SECONDS:
                for message_id in consumer.unreported():
                    LOGGER.error("how dispatch %s ended could not be stored and is lost with this process", message_id)
                if consumer.local_jobs():
                    LOGGER.error("%d local job(s) could not be ended", len(consumer.local_jobs()))
                break
            steps = [self._send_heartbeat, self._take_cancellation, consumer.process_once]
            if over and consumer.local_jobs():
                LOGGER.warning("ending %d local job(s): the Agent has to stop", len(consumer.local_jobs()))
                steps.insert(0, partial(consumer.end_local_jobs, _STOPPED))
            # The jobs after each: a database that hangs takes a minute of every one.
            for step in [each for part in steps for each in (part, consumer.tend)]:
                try:
                    step()
                except Exception as error:  # noqa: BLE001 - one that fails must not keep a job from being reported
                    LOGGER.warning("while the Agent stops: %s", type(error).__name__)
                    time.sleep(0.5)
                mark_ready(self._ready_file)

    def _purge_journal(self, now: datetime) -> bool:
        """Purge every journal table this Agent uses; True if rows may remain."""
        cutoff = now - timedelta(days=self._settings.retention_days)
        batch_size = self._settings.retention_batch_size
        _, behind = drain(
            {
                name: partial(store.purge_completed, cutoff, batch_size)
                for name, store in self._purged_stores.items()
            },
            batch_size,
        )
        return bool(behind)

    def close(self) -> None:
        for closeable in reversed(self._owned_closeables):
            closeable.close()
        self._bus.close()


def main(arguments: Optional[Sequence[str]] = None) -> None:
    # Before any secret is read: a same-user process (an unisolated
    # LOCAL_POD job) cannot read this process's /proc/<pid> files.
    local_isolation.protect_agent_process()
    parser = argparse.ArgumentParser(prog="artio_orchestra_agent")
    secretenv.add_arguments(parser)
    secretenv.configure_from_arguments(parser.parse_args(arguments))
    # The Agent's own account of what it does: JSON lines to stdout, like
    # the Master's. Without it a held dispatch was indistinguishable from a
    # stuck one.
    if os.environ.get("ARTIO_ORCHESTRA_JSON_LOGGING", "").lower() in ("1", "true", "yes"):
        configure_json_logging("artio_orchestra_agent", logging.INFO)
    else:
        logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    application = AgentApplication(AgentSettings.from_environment())
    # Every setting is in memory now: none stays in the environment for a
    # job (or anything else this process starts) to inherit.
    removed = local_isolation.scrub_agent_environment()
    LOGGER.info("removed %d Agent setting(s) from the process environment", len(removed))
    signal.signal(signal.SIGTERM, application.stop)
    signal.signal(signal.SIGINT, application.stop)
    try:
        application.run()
    finally:
        application.close()
