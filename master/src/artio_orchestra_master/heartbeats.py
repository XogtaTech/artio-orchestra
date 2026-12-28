import json
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from enum import Enum
from threading import RLock
from typing import Iterable, List, Optional, Tuple

from artio_orchestra_core import ChildHeartbeat, ContractCodec, ContractDecodeError
from artio_orchestra_kafka import ConsumerRetryCoordinator, DeadLetterPublisher, MessageBus, TopicNames
from artio_orchestra_master.postgres import PostgresConnection, PostgresRow
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


@dataclass(frozen=True)
class ChildHeartbeatRecord:
    project_id: str
    child_airflow_ref: str
    agent_id: str
    reported_at: datetime
    airflow_version: str
    executor: str
    triggerer_enabled: bool
    generic_dag_version: str
    #: Since when the Agent takes no work, and why.
    paused_since: Optional[datetime] = None
    paused_reason: Optional[str] = None


class ChildHealthStatus(str, Enum):
    HEALTHY = "HEALTHY"
    #: It lives and takes no work: its database or broker does not answer.
    PAUSED = "PAUSED"
    STALE = "STALE"
    UNREPORTED = "UNREPORTED"


@dataclass(frozen=True)
class ChildAirflowHealth:
    project_id: str
    child_airflow_ref: str
    status: ChildHealthStatus
    agent_id: Optional[str] = None
    reported_at: Optional[datetime] = None
    airflow_version: Optional[str] = None
    executor: Optional[str] = None
    triggerer_enabled: Optional[bool] = None
    generic_dag_version: Optional[str] = None
    paused_since: Optional[datetime] = None
    paused_reason: Optional[str] = None


def _paused(heartbeat: ChildHeartbeat) -> Tuple[Optional[str], Optional[str]]:
    """What a paused Agent says in its heartbeat's extra attributes."""
    try:
        said = json.loads(heartbeat.envelope.extra_attributes or b"{}")["artio_orchestra_paused"]
        since = datetime.fromisoformat(said["since"])
        if since.tzinfo is None:
            return None, None
        return since.isoformat(), str(said.get("reason", ""))[:512]
    except (AttributeError, KeyError, TypeError, ValueError):
        return None, None


class PostgresHeartbeatStore:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "child_heartbeats")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def record(self, heartbeat: ChildHeartbeat) -> bool:
        envelope = heartbeat.envelope
        values = (
            envelope.project_id,
            heartbeat.child_airflow_ref,
            envelope.source,
            envelope.timestamp.isoformat(),
            heartbeat.airflow_version,
            heartbeat.executor,
            int(heartbeat.triggerer_enabled),
            heartbeat.generic_dag_version,
            *_paused(heartbeat),
        )
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                INSERT INTO child_heartbeats (
                    project_id, child_airflow_ref, agent_id, reported_at,
                    airflow_version, executor, triggerer_enabled, generic_dag_version,
                    paused_since, paused_reason
                ) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                ON CONFLICT(project_id, child_airflow_ref) DO UPDATE SET
                    agent_id = excluded.agent_id,
                    reported_at = excluded.reported_at,
                    airflow_version = excluded.airflow_version,
                    executor = excluded.executor,
                    triggerer_enabled = excluded.triggerer_enabled,
                    generic_dag_version = excluded.generic_dag_version,
                    paused_since = excluded.paused_since,
                    paused_reason = excluded.paused_reason
                WHERE excluded.reported_at > child_heartbeats.reported_at
                """,
                values,
            )
        return cursor.rowcount == 1

    def list_for_project(self, project_id: str) -> List[ChildHeartbeatRecord]:
        with self._lock:
            rows = self._connection.execute(
                "SELECT * FROM child_heartbeats WHERE project_id = %s ORDER BY child_airflow_ref",
                (project_id,),
            ).fetchall()
        return [self._decode(row) for row in rows]

    def health_for_project(
        self,
        project_id: str,
        child_airflow_refs: Iterable[str],
        now: datetime,
        stale_after: timedelta,
    ) -> List[ChildAirflowHealth]:
        if stale_after <= timedelta(0):
            raise ValueError("heartbeat stale threshold must be positive")
        records = {item.child_airflow_ref: item for item in self.list_for_project(project_id)}
        result = []
        for child_airflow_ref in sorted(set(child_airflow_refs)):
            heartbeat = records.get(child_airflow_ref)
            if heartbeat is None:
                result.append(ChildAirflowHealth(
                    project_id=project_id,
                    child_airflow_ref=child_airflow_ref,
                    status=ChildHealthStatus.UNREPORTED,
                ))
                continue
            reported_at = heartbeat.reported_at
            if reported_at.tzinfo is None:
                reported_at = reported_at.replace(tzinfo=timezone.utc)
            status = (
                ChildHealthStatus.STALE if now - reported_at > stale_after
                else ChildHealthStatus.PAUSED if heartbeat.paused_since is not None
                else ChildHealthStatus.HEALTHY
            )
            result.append(ChildAirflowHealth(
                project_id=heartbeat.project_id,
                child_airflow_ref=heartbeat.child_airflow_ref,
                status=status,
                agent_id=heartbeat.agent_id,
                reported_at=reported_at,
                airflow_version=heartbeat.airflow_version,
                executor=heartbeat.executor,
                triggerer_enabled=heartbeat.triggerer_enabled,
                generic_dag_version=heartbeat.generic_dag_version,
                paused_since=heartbeat.paused_since,
                paused_reason=heartbeat.paused_reason,
            ))
        return result

    def close(self) -> None:
        self._connection.close()

    @staticmethod
    def _decode(row: PostgresRow) -> ChildHeartbeatRecord:
        return ChildHeartbeatRecord(
            project_id=row["project_id"],
            child_airflow_ref=row["child_airflow_ref"],
            agent_id=row["agent_id"],
            reported_at=datetime.fromisoformat(row["reported_at"]),
            airflow_version=row["airflow_version"],
            executor=row["executor"],
            triggerer_enabled=bool(row["triggerer_enabled"]),
            generic_dag_version=row["generic_dag_version"],
            paused_since=datetime.fromisoformat(row["paused_since"]) if row["paused_since"] else None,
            paused_reason=row["paused_reason"],
        )


class HeartbeatConsumer:
    def __init__(
        self,
        tenant_id: str,
        bus: MessageBus,
        codec: ContractCodec,
        store: PostgresHeartbeatStore,
        consumer_group: str = "artio-orchestra-master-heartbeats",
        dead_letter_publisher=None,
        retry_coordinator: Optional[ConsumerRetryCoordinator] = None,
    ) -> None:
        self._topic = TopicNames.heartbeats(tenant_id)
        self._bus = bus
        self._codec = codec
        self._store = store
        self._consumer_group = consumer_group
        self._dead_letters = dead_letter_publisher or DeadLetterPublisher(tenant_id, bus, codec)
        self._retries = retry_coordinator

    def process_once(self) -> Optional[ChildHeartbeat]:
        record = self._bus.poll(self._topic, self._consumer_group)
        if record is None:
            return None
        if self._retries is not None:
            retry = self._retries.prepare(record, self._consumer_group)
            if retry is not None and retry.status == "EXHAUSTED":
                self._dead_letters.quarantine(
                    record, self._consumer_group,
                    self._retries.exhausted_error(retry),
                )
                self._retries.succeeded(record, self._consumer_group)
                return None
        try:
            return self._process_record(record)
        except Exception as error:
            if self._retries is None:
                raise
            retry = self._retries.failed(record, self._consumer_group, error)
            if retry.status != "EXHAUSTED":
                raise
            self._dead_letters.quarantine(
                record, self._consumer_group,
                self._retries.exhausted_error(retry),
            )
            self._retries.succeeded(record, self._consumer_group)
            return None

    def _process_record(self, record) -> Optional[ChildHeartbeat]:
        try:
            heartbeat = self._codec.decode_heartbeat(record.value)
            if record.key != heartbeat.envelope.project_id:
                raise ValueError("heartbeat project does not match Kafka record key")
        except (ContractDecodeError, ValueError) as error:
            self._dead_letters.quarantine(record, self._consumer_group, error)
            if self._retries is not None:
                self._retries.succeeded(record, self._consumer_group)
            return None
        self._store.record(heartbeat)
        self._bus.acknowledge(record, self._consumer_group)
        if self._retries is not None:
            self._retries.succeeded(record, self._consumer_group)
        return heartbeat