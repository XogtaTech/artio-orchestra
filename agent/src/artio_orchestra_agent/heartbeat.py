import json
from datetime import datetime, timezone
from typing import Optional
from uuid import uuid4

from artio_orchestra_core import ChildHeartbeat, ContractCodec, Envelope, MessageType
from artio_orchestra_kafka import MessageBus, TopicNames


#: The heartbeat's extra attribute that says why an Agent takes no work.
PAUSED_KEY = "artio_orchestra_paused"


class ChildHeartbeatReporter:
    def __init__(
        self,
        agent_id: str,
        tenant_id: str,
        project_id: str,
        child_airflow_ref: str,
        bus: MessageBus,
        codec: ContractCodec,
        airflow_version: str = "3.2.2",
        executor: str = "KubernetesExecutor",
        triggerer_enabled: bool = True,
        generic_dag_version: str = "1.0.0",
    ) -> None:
        self._agent_id = agent_id
        self._tenant_id = tenant_id
        self._project_id = project_id
        self._child_airflow_ref = child_airflow_ref
        self._bus = bus
        self._codec = codec
        self._airflow_version = airflow_version
        self._executor = executor
        self._triggerer_enabled = triggerer_enabled
        self._generic_dag_version = generic_dag_version

    def publish(
        self, reported_at=None, paused_since: Optional[datetime] = None, paused_reason: str = "",
    ) -> ChildHeartbeat:
        attributes = b""
        if paused_since is not None:
            attributes = json.dumps({PAUSED_KEY: {
                "since": paused_since.isoformat(), "reason": paused_reason,
            }}, separators=(",", ":"), sort_keys=True).encode("utf-8")
        timestamp = reported_at or _utc_now_millis()
        heartbeat = ChildHeartbeat(
            envelope=Envelope(
                message_id=str(uuid4()),
                correlation_id=str(uuid4()),
                message_type=MessageType.CHILD_HEARTBEAT,
                timestamp=timestamp,
                source=self._agent_id,
                target="master.heartbeat-consumer",
                project_id=self._project_id,
                tenant_id=self._tenant_id,
                extra_attributes=attributes,
            ),
            child_airflow_ref=self._child_airflow_ref,
            airflow_version=self._airflow_version,
            executor=self._executor,
            triggerer_enabled=self._triggerer_enabled,
            generic_dag_version=self._generic_dag_version,
        )
        self._bus.publish(
            TopicNames.heartbeats(self._tenant_id),
            self._project_id,
            self._codec.encode(heartbeat),
        )
        return heartbeat


def _utc_now_millis() -> datetime:
    current = datetime.now(timezone.utc)
    return current.replace(microsecond=(current.microsecond // 1000) * 1000)