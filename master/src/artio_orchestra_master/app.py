import argparse
import json
import os
import signal
import socket
from datetime import datetime, timedelta, timezone
from dataclasses import dataclass
from pathlib import Path
from threading import Event
from typing import Any, Callable, Mapping, Optional, Sequence

from artio_orchestra_calendar import CalendarRegistry
from artio_orchestra_core import ContractCodec, Ed25519BundleVerifier, secretenv
from artio_orchestra_core.health import mark_ready
from artio_orchestra_identity import (
    IdentityBroker,
    exchange_provider_from_environment,
    workload_identity_broker,
)
from artio_orchestra_identity.own_link import egress_proxy
from artio_orchestra_kafka import (
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    KafkaBus,
    KafkaClientConfig,
)
from artio_orchestra_kafka.postgres_bus import PostgresBus

from artio_orchestra_master.actions import ForceDownstreamEnqueuer, NotificationEnqueuer, PostRunActionExecutor, RerunDispatcher
from artio_orchestra_master.dispatcher import Dispatcher
from artio_orchestra_master.dispatch_outbox import DispatchPublisher
from artio_orchestra_master.heartbeats import HeartbeatConsumer
from artio_orchestra_master.outcomes import OutcomeConsumer
from artio_orchestra_master.governance import GovernanceBundleImporter
from artio_orchestra_master.notifications import (
    NotificationDeliveryWorker,
    WebhookNotificationTransport,
)
from artio_orchestra_master.scheduler_loop import NotificationSlaEscalation
from artio_orchestra_master.retention import (
    MasterRetentionCoordinator,
    RetentionPolicy,
)
from artio_orchestra_master.scheduler import MasterScheduler
from artio_orchestra_master.scheduler_loop import ManualRunProcessor, SchedulerLoop
from artio_orchestra_master.scheduler_partitions import SchedulerPartitioner, SchedulingUnitSource
from artio_orchestra_master.storage import MasterStorageConfiguration


@dataclass(frozen=True)
class MasterSettings:
    tenant_id: str
    repository_root: Path
    kafka: Optional[KafkaClientConfig]
    postgres_dsn: str = ""
    transport: str = "kafka"
    bus_database: Optional[str] = None
    scheduler_poll_seconds: float = 15.0
    scheduler_max_catchup_dispatches: int = 100
    scheduler_max_catchup_minutes: int = 10080
    scheduler_leader_lease_seconds: int = 60
    scheduler_leader_id: str = ""
    consumer_retry: ConsumerRetrySettings = ConsumerRetrySettings()
    retention: RetentionPolicy = RetentionPolicy()
    governance_verification_keys: Optional[Mapping[str, Path]] = None
    governance_source_keys: Optional[Mapping[str, str]] = None
    workload_allowances: Optional[Mapping[str, int]] = None

    @classmethod
    def from_environment(cls, environment: Optional[Mapping[str, str]] = None) -> "MasterSettings":
        values = environment if environment is not None else os.environ

        def required(name: str) -> str:
            value = values.get(name, "").strip()
            if not value:
                raise ValueError("{} is required".format(name))
            return value

        poll_seconds = float(values.get("ARTIO_ORCHESTRA_SCHEDULER_POLL_SECONDS", "15"))
        if poll_seconds <= 0:
            raise ValueError("ARTIO_ORCHESTRA_SCHEDULER_POLL_SECONDS must be positive")
        max_dispatches = int(values.get("ARTIO_ORCHESTRA_SCHEDULER_MAX_CATCHUP_DISPATCHES", "100"))
        max_minutes = int(values.get("ARTIO_ORCHESTRA_SCHEDULER_MAX_CATCHUP_MINUTES", "10080"))
        leader_lease_seconds = int(values.get("ARTIO_ORCHESTRA_SCHEDULER_LEADER_LEASE_SECONDS", "60"))
        leader_id = values.get("ARTIO_ORCHESTRA_SCHEDULER_LEADER_ID", socket.gethostname()).strip()
        if max_dispatches < 1 or max_minutes < 1 or leader_lease_seconds < 1:
            raise ValueError("scheduler catch-up limits must be positive")
        if not leader_id:
            raise ValueError("ARTIO_ORCHESTRA_SCHEDULER_LEADER_ID is required")
        storage = MasterStorageConfiguration.from_environment(values)
        transport = values.get("ARTIO_ORCHESTRA_TRANSPORT", "kafka").strip().lower()
        if transport not in {"kafka", "postgres"}:
            raise ValueError("ARTIO_ORCHESTRA_TRANSPORT must be kafka or postgres")
        if transport == "postgres":
            bus_database = secretenv.require("ARTIO_ORCHESTRA_BUS_DATABASE", values, dsn=True)
        else:
            bus_database = None
        verification_keys = _path_mapping(
            values.get("ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS", ""),
            "ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS",
        )
        source_keys = _text_mapping(
            values.get("ARTIO_ORCHESTRA_GOVERNANCE_SOURCE_KEYS", ""),
            "ARTIO_ORCHESTRA_GOVERNANCE_SOURCE_KEYS",
        )
        workload_allowances = {
            project_id: int(allowance)
            for project_id, allowance in _text_mapping(
                values.get("ARTIO_ORCHESTRA_WORKLOAD_ALLOWANCES", ""),
                "ARTIO_ORCHESTRA_WORKLOAD_ALLOWANCES",
            ).items()
        }
        if any(allowance < 0 for allowance in workload_allowances.values()):
            raise ValueError("ARTIO_ORCHESTRA_WORKLOAD_ALLOWANCES cannot contain negative values")
        return cls(
            tenant_id=required("ARTIO_ORCHESTRA_TENANT_ID"),
            repository_root=Path(required("ARTIO_ORCHESTRA_REPOSITORY_ROOT")),
            kafka=(
                KafkaClientConfig(
                    bootstrap_servers=required("ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS"),
                    sasl_username=required("ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME"),
                    sasl_password=secretenv.require("ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD", values),
                    ssl_ca_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION"),
                    ssl_certificate_location=required(
                        "ARTIO_ORCHESTRA_KAFKA_SSL_CERTIFICATE_LOCATION"
                    ),
                    ssl_key_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_KEY_LOCATION"),
                    client_id="artio-orchestra-master",
                )
                if transport == "kafka"
                else None
            ),
            postgres_dsn=storage.postgres_dsn,
            transport=transport,
            bus_database=bus_database,
            scheduler_poll_seconds=poll_seconds,
            scheduler_max_catchup_dispatches=max_dispatches,
            scheduler_max_catchup_minutes=max_minutes,
            scheduler_leader_lease_seconds=leader_lease_seconds,
            scheduler_leader_id=leader_id,
            consumer_retry=ConsumerRetrySettings(
                max_attempts=int(values.get("ARTIO_ORCHESTRA_CONSUMER_RETRY_MAX_ATTEMPTS", "5")),
                base_backoff_seconds=float(values.get("ARTIO_ORCHESTRA_CONSUMER_RETRY_BASE_SECONDS", "2")),
                max_backoff_seconds=float(values.get("ARTIO_ORCHESTRA_CONSUMER_RETRY_MAX_SECONDS", "300")),
            ),
            retention=RetentionPolicy(
                terminal_days=int(values.get("ARTIO_ORCHESTRA_RETENTION_DAYS", "30")),
                audit_days=int(values.get("ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS", "365")),
                purge_interval_seconds=float(values.get("ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS", "3600")),
                batch_size=int(values.get("ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE", "1000")),
            ),
            governance_verification_keys=verification_keys or None,
            governance_source_keys=source_keys or None,
            workload_allowances=workload_allowances or None,
        )


def _identity_broker(environment: Optional[Mapping[str, str]] = None) -> IdentityBroker:
    """The dispatchers' identity broker, with the identity exchange when
    ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_FILE configures it. A broken exchange
    configuration stops the process at startup rather than at a dispatch."""
    return workload_identity_broker(
        exchange_provider=exchange_provider_from_environment(
            environment if environment is not None else os.environ
        )
    )


def _bus_for(settings: MasterSettings):
    """Build the configured Master/Child transport.

    ``kafka`` (default) uses the production Kafka client; ``postgres`` runs
    the same MessageBus contract over the durable database bus for mature
    workspaces that operate PostgreSQL but not Kafka.
    """
    if settings.transport == "postgres":
        return PostgresBus(
            settings.bus_database,
            lease_seconds=int(os.environ.get("ARTIO_ORCHESTRA_BUS_LEASE_SECONDS", "300")),
            # The Master's role owns the bus database: it creates the
            # Agents' journal tables too, so an Agent's role needs only rows.
            agent_journal=True,
        )
    return KafkaBus.from_config(settings.kafka)


def _environment_registry(settings: MasterSettings):
    return _storage_configuration(settings).registry()


def _storage_configuration(settings) -> MasterStorageConfiguration:
    return MasterStorageConfiguration(settings.postgres_dsn)


def _workload_meter(settings: MasterSettings):
    meter = _storage_configuration(settings).workload_meter()
    for project_id, allowance in (settings.workload_allowances or {}).items():
        meter.set_allowance(project_id, allowance)
    return meter


def _text_mapping(raw: str, name: str):
    if not raw.strip():
        return {}
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError("{} must be valid JSON".format(name)) from error
    if not isinstance(value, dict) or any(
        not isinstance(key, str)
        or not key.strip()
        or not isinstance(item, str)
        or not item.strip()
        for key, item in value.items()
    ):
        raise ValueError("{} must be a JSON object of non-empty strings".format(name))
    return {key.strip(): item.strip() for key, item in value.items()}


def _path_mapping(raw: str, name: str):
    return {key: Path(value) for key, value in _text_mapping(raw, name).items()}


@dataclass(frozen=True)
class NotificationDeliverySettings:
    postgres_dsn: str
    endpoints: Mapping[str, Any]
    poll_seconds: float = 5.0
    retry_after_seconds: int = 60
    lease_seconds: int = 60
    batch_size: int = 100
    timeout_seconds: float = 10.0
    retention: RetentionPolicy = RetentionPolicy()

    @classmethod
    def from_environment(cls, environment: Optional[Mapping[str, str]] = None) -> "NotificationDeliverySettings":
        values = environment if environment is not None else os.environ
        # The routes carry Slack webhook URLs and PagerDuty routing keys, so
        # they are a secret: read from the _FILE form like the others.
        raw_endpoints = secretenv.load("ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS", values)
        if not raw_endpoints.strip():
            raise ValueError("ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS_FILE is required")
        try:
            endpoints = json.loads(raw_endpoints)
        except json.JSONDecodeError as error:
            raise ValueError("ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS must be valid JSON") from error
        if not isinstance(endpoints, dict) or not endpoints or any(
            not isinstance(channel, str) or not channel.strip()
            for channel in endpoints
        ):
            raise ValueError("ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS must be a non-empty channel object")
        try:
            for channel, configured in endpoints.items():
                WebhookNotificationTransport._route(configured, channel)
        except ValueError as error:
            raise ValueError("ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS: {}".format(error)) from error
        # The customer's egress proxy is honoured; a malformed one is refused
        # here, naming the variable.
        egress_proxy(values)
        storage = MasterStorageConfiguration.from_environment(values)
        settings = cls(
            postgres_dsn=storage.postgres_dsn,
            endpoints=endpoints,
            poll_seconds=float(values.get("ARTIO_ORCHESTRA_NOTIFICATION_POLL_SECONDS", "5")),
            retry_after_seconds=int(values.get("ARTIO_ORCHESTRA_NOTIFICATION_RETRY_SECONDS", "60")),
            lease_seconds=int(values.get("ARTIO_ORCHESTRA_NOTIFICATION_LEASE_SECONDS", "60")),
            batch_size=int(values.get("ARTIO_ORCHESTRA_NOTIFICATION_BATCH_SIZE", "100")),
            timeout_seconds=float(values.get("ARTIO_ORCHESTRA_NOTIFICATION_TIMEOUT_SECONDS", "10")),
            retention=RetentionPolicy(
                terminal_days=int(values.get("ARTIO_ORCHESTRA_RETENTION_DAYS", "30")),
                purge_interval_seconds=float(values.get("ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS", "3600")),
                batch_size=int(values.get("ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE", "1000")),
            ),
        )
        if min(
            settings.poll_seconds,
            settings.retry_after_seconds,
            settings.lease_seconds,
            settings.batch_size,
            settings.timeout_seconds,
        ) <= 0:
            raise ValueError("notification delivery limits must be positive")
        return settings


class OutcomeConsumerApplication:
    def __init__(
        self,
        settings: MasterSettings,
        bus: Optional[Any] = None,
        consumer: Optional[Any] = None,
        heartbeat_consumer: Optional[Any] = None,
        state_store: Optional[Any] = None,
        identity_broker: Optional[IdentityBroker] = None,
        retention_coordinator: Optional[MasterRetentionCoordinator] = None,
        governance_uri_resolver: Optional[Any] = None,
        governance_verifier: Optional[Any] = None,
        trend_store: Optional[Any] = None,
        ready_file: Path = Path("/tmp/artio-orchestra-ready"),  # nosec B108 -- FP: readiness heartbeat in the container-private /tmp (an emptyDir in the chart); it holds a timestamp only and is written with mkstemp + os.replace
    ) -> None:
        self._bus = bus or _bus_for(settings)
        self._state_store = state_store
        self._owned_closeables = []
        self._worker_metrics = None
        if consumer is None and self._state_store is None:
            self._state_store = _storage_configuration(settings).states()
            self._owned_closeables.append(self._state_store)
        action_executor = None
        if consumer is None:
            if (
                governance_verifier is None
                and settings.governance_verification_keys is not None
            ):
                governance_verifier = Ed25519BundleVerifier.from_pem(
                    {
                        key_id: path.read_bytes()
                        for key_id, path in settings.governance_verification_keys.items()
                    },
                    settings.governance_source_keys,
                )
            storage = _storage_configuration(settings)
            retry_store = storage.consumer_retries()
            self._owned_closeables.append(retry_store)
            retries = ConsumerRetryCoordinator(retry_store, settings.consumer_retry)
            registry = storage.registry()
            schedules = storage.schedules(registry)
            executions = storage.actions()
            run_requests = storage.run_requests()
            notifications = storage.notifications()
            heartbeats = storage.heartbeats()
            audits = storage.audits()
            metrics = storage.retention_metrics()
            datasets = storage.datasets()
            evidence = storage.evidence()
            dispatch_outbox = storage.dispatch_outbox()
            self._owned_closeables.append(dispatch_outbox)
            workload_meter = _workload_meter(settings)
            self._owned_closeables.append(workload_meter)
            if trend_store is None:
                trend_store = storage.run_trends()
                self._owned_closeables.append(trend_store)
            self._worker_metrics = metrics
            codec = ContractCodec(settings.repository_root)
            dispatcher = Dispatcher(
                registry,
                self._bus,
                codec,
                identity_broker=identity_broker or _identity_broker(),
                # A retry goes out as every dispatch does: recorded once under
                # its id, and sent by the scheduler.
                outbox=dispatch_outbox,
                workload_meter=workload_meter,
            )
            action_executor = PostRunActionExecutor(
                schedules,
                executions,
                self._state_store,
                rerun_dispatcher=RerunDispatcher(
                    schedules, dispatcher, dispatch_outbox, codec, states=self._state_store),
                downstream_enqueuer=ForceDownstreamEnqueuer(run_requests),
                notification_enqueuer=NotificationEnqueuer(notifications),
            )
            retention_coordinator = retention_coordinator or MasterRetentionCoordinator(
                settings.retention,
                state_store=self._state_store,
                audit_store=audits,
                metrics_store=metrics,
                # Kafka expires its own messages; an Agent's role may not
                # delete them from the bus database.
                message_bus=self._bus if settings.transport == "postgres" else None,
                consumer_retries=retry_store,
            )
            self._owned_closeables.extend((heartbeats, notifications, run_requests, executions, schedules, registry, audits, metrics, datasets, evidence))
            heartbeat_consumer = heartbeat_consumer or HeartbeatConsumer(
                settings.tenant_id,
                self._bus,
                codec,
                heartbeats,
                retry_coordinator=retries,
            )
        self._consumer = consumer or OutcomeConsumer(
            settings.tenant_id,
            self._bus,
            ContractCodec(settings.repository_root),
            state_sink=self._state_store,
            action_executor=action_executor,
            retry_coordinator=retries if consumer is None else None,
            governance_importer=(
                GovernanceBundleImporter(
                    datasets,
                    evidence,
                    uri_resolver=governance_uri_resolver,
                    verifier=governance_verifier,
                )
                if consumer is None
                else None
            ),
            trend_sink=trend_store,
        )
        self._heartbeat_consumer = heartbeat_consumer
        self._retention_coordinator = retention_coordinator
        self._next_retention = datetime.now(timezone.utc)
        self._ready_file = ready_file
        self._running = True

    def stop(self, signum=None, frame=None) -> None:
        self._running = False

    def run(self) -> None:
        while self._running:
            try:
                self._consumer.process_once()
                if self._heartbeat_consumer is not None:
                    self._heartbeat_consumer.process_once()
                now = datetime.now(timezone.utc)
                if self._retention_coordinator is not None and now >= self._next_retention:
                    self._retention_coordinator.run_once(now)
                    self._next_retention = now + timedelta(
                        seconds=self._retention_coordinator.purge_interval_seconds
                    )
                mark_ready(self._ready_file)
                if self._worker_metrics is not None:
                    self._worker_metrics.record_worker_cycle("outcome-consumer", now)
            except Exception:
                if self._worker_metrics is not None:
                    self._worker_metrics.record_worker_failure(
                        "outcome-consumer", datetime.now(timezone.utc)
                    )
                raise

    def close(self) -> None:
        for closeable in self._owned_closeables:
            closeable.close()
        self._bus.close()


class SchedulerApplication:
    def __init__(
        self,
        settings: MasterSettings,
        scheduler_loop: Optional[Any] = None,
        closeables: Sequence[Any] = (),
        clock: Optional[Callable[[], datetime]] = None,
        identity_broker: Optional[IdentityBroker] = None,
        retention_coordinator: Optional[MasterRetentionCoordinator] = None,
        ready_file: Path = Path("/tmp/artio-orchestra-ready"),  # nosec B108 -- FP: readiness heartbeat in the container-private /tmp (an emptyDir in the chart); it holds a timestamp only and is written with mkstemp + os.replace
        partitioner: Optional[Any] = None,
    ) -> None:
        self._settings = settings
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._stop_event = Event()
        self._closeables = list(closeables)
        self._worker_metrics = None
        if scheduler_loop is None:
            storage = _storage_configuration(settings)
            bus = _bus_for(settings)
            registry = storage.registry()
            calendars = storage.calendars()
            schedules = storage.schedules(registry)
            ledger = storage.dispatch_ledger()
            run_requests = storage.run_requests()
            states = storage.states()
            outbox = storage.dispatch_outbox()
            notification_outbox = storage.notifications()
            metrics = storage.retention_metrics()
            agent_groups = storage.agent_groups()
            workload_meter = _workload_meter(settings)
            self._closeables.append(workload_meter)
            self._worker_metrics = metrics
            codec = ContractCodec(settings.repository_root)
            dispatcher = Dispatcher(
                registry,
                bus,
                codec,
                identity_broker=identity_broker or _identity_broker(),
                outbox=outbox,
                workload_meter=workload_meter,
            )
            scheduler_loop = SchedulerLoop(
                MasterScheduler(CalendarRegistry(calendars.list_all()), dispatcher),
                schedules,
                states,
                ledger,
                manual_runs=ManualRunProcessor(schedules, run_requests, dispatcher, states),
                dispatch_publisher=DispatchPublisher(outbox, bus, codec=codec),
                max_catchup_dispatches=settings.scheduler_max_catchup_dispatches,
                max_catchup_minutes=settings.scheduler_max_catchup_minutes,
                sla_escalation=NotificationSlaEscalation(notification_outbox),
            )
            retention_coordinator = retention_coordinator or MasterRetentionCoordinator(
                settings.retention,
                state_store=states,
                dispatch_outbox=outbox,
                metrics_store=metrics,
                dispatch_ledger=ledger,
                run_requests=run_requests,
            )
            # Every replica takes a fair share of the scheduling units; one
            # replica alone holds them all and schedules exactly as a single
            # scheduler always has.
            partitioner = SchedulerPartitioner(
                SchedulingUnitSource(agent_groups, registry),
                storage.scheduler_leases(),
                settings.scheduler_leader_id,
                settings.scheduler_leader_lease_seconds,
                settings.scheduler_poll_seconds,
            )
            # Closing the partitioner hands this replica's units to the others
            # at once instead of after its leases expire. It is closed first,
            # so a store failing to close cannot keep it from doing that.
            self._closeables[:0] = [partitioner]
            self._closeables.extend((outbox, states, run_requests, ledger, schedules, calendars, registry, agent_groups, metrics, notification_outbox, bus))
        self._scheduler_loop = scheduler_loop
        self._partitioner = partitioner
        self._retention_coordinator = retention_coordinator
        self._next_retention = self._clock()
        self._ready_file = ready_file

    def stop(self, signum=None, frame=None) -> None:
        self._stop_event.set()

    def run(self) -> None:
        while not self._stop_event.is_set():
            try:
                now = self._clock()
                if self._partitioner is None:
                    coordinator = True
                    self._scheduler_loop.run_once(now)
                else:
                    assignment = self._partitioner.assign(now)
                    coordinator = assignment.coordinator
                    self._scheduler_loop.run_once(now, assignment)
                # Retention purges the whole database, so it is the one job
                # that runs once across replicas, under the coordinator lease.
                if coordinator and self._retention_coordinator is not None and now >= self._next_retention:
                    self._retention_coordinator.run_once(now)
                    self._next_retention = now + timedelta(
                        seconds=self._retention_coordinator.purge_interval_seconds
                    )
                mark_ready(self._ready_file)
                if self._worker_metrics is not None:
                    self._worker_metrics.record_worker_cycle("scheduler", now)
                self._stop_event.wait(self._settings.scheduler_poll_seconds)
            except Exception:
                if self._worker_metrics is not None:
                    self._worker_metrics.record_worker_failure(
                        "scheduler", datetime.now(timezone.utc)
                    )
                raise

    def close(self) -> None:
        for closeable in self._closeables:
            closeable.close()


class NotificationDeliveryApplication:
    def __init__(
        self,
        settings: NotificationDeliverySettings,
        worker: Optional[Any] = None,
        closeables: Sequence[Any] = (),
        clock: Optional[Callable[[], datetime]] = None,
        retention_coordinator: Optional[MasterRetentionCoordinator] = None,
        ready_file: Path = Path("/tmp/artio-orchestra-ready"),  # nosec B108 -- FP: readiness heartbeat in the container-private /tmp (an emptyDir in the chart); it holds a timestamp only and is written with mkstemp + os.replace
    ) -> None:
        self._settings = settings
        self._clock = clock or (lambda: datetime.now(timezone.utc))
        self._stop_event = Event()
        self._closeables = list(closeables)
        self._worker_metrics = None
        if worker is None:
            storage = _storage_configuration(settings)
            outbox = storage.notifications()
            metrics = storage.retention_metrics()
            self._worker_metrics = metrics
            worker = NotificationDeliveryWorker(
                outbox,
                WebhookNotificationTransport(settings.endpoints, settings.timeout_seconds),
                settings.retry_after_seconds,
                settings.lease_seconds,
            )
            retention_coordinator = retention_coordinator or MasterRetentionCoordinator(
                settings.retention,
                notification_outbox=outbox,
                metrics_store=metrics,
            )
            self._closeables.extend((outbox, metrics))
        self._worker = worker
        self._retention_coordinator = retention_coordinator
        self._next_retention = self._clock()
        self._ready_file = ready_file

    def stop(self, signum=None, frame=None) -> None:
        self._stop_event.set()

    def run(self) -> None:
        while not self._stop_event.is_set():
            try:
                now = self._clock()
                self._worker.run_once(now, self._settings.batch_size)
                if self._retention_coordinator is not None and now >= self._next_retention:
                    self._retention_coordinator.run_once(now)
                    self._next_retention = now + timedelta(
                        seconds=self._retention_coordinator.purge_interval_seconds
                    )
                mark_ready(self._ready_file)
                if self._worker_metrics is not None:
                    self._worker_metrics.record_worker_cycle("notification-delivery", now)
                self._stop_event.wait(self._settings.poll_seconds)
            except Exception:
                if self._worker_metrics is not None:
                    self._worker_metrics.record_worker_failure(
                        "notification-delivery", datetime.now(timezone.utc)
                    )
                raise

    def close(self) -> None:
        for closeable in self._closeables:
            closeable.close()


def main(arguments: Optional[Sequence[str]] = None) -> None:
    parser = argparse.ArgumentParser(prog="artio_orchestra_master")
    parser.add_argument("role", choices=("outcome-consumer", "scheduler", "notification-delivery"))
    secretenv.add_arguments(parser)
    parsed = parser.parse_args(arguments)
    secretenv.configure_from_arguments(parsed)
    if parsed.role == "outcome-consumer":
        application = OutcomeConsumerApplication(MasterSettings.from_environment())
    elif parsed.role == "scheduler":
        application = SchedulerApplication(MasterSettings.from_environment())
    else:
        application = NotificationDeliveryApplication(NotificationDeliverySettings.from_environment())
    signal.signal(signal.SIGTERM, application.stop)
    signal.signal(signal.SIGINT, application.stop)
    try:
        application.run()
    finally:
        application.close()
