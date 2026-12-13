import logging
from dataclasses import replace
from typing import Optional

from artio_orchestra_core import ContractCodec, ExecutionMode, WorkDispatch
from artio_orchestra_identity import IdentityBroker, IdentityRequest, workload_identity_broker
from artio_orchestra_identity.exchange import SCHEME as EXCHANGE_SCHEME
from artio_orchestra_kafka import MessageBus, TopicNames
from artio_orchestra_master.dispatch_outbox import DispatchRecord
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry

LOGGER = logging.getLogger("artio-orchestra.master.dispatcher")


class Dispatcher:
    def __init__(
        self,
        registry: PostgresEnvironmentRegistry,
        bus: MessageBus,
        codec: ContractCodec,
        identity_broker: Optional[IdentityBroker] = None,
        outbox=None,
        workload_meter=None,
    ) -> None:
        self._registry = registry
        self._bus = bus
        self._codec = codec
        self._identity_broker = identity_broker or workload_identity_broker()
        self._outbox = outbox
        self._workload_meter = workload_meter

    def dispatch(self, work: WorkDispatch, preferred_agent: Optional[str] = None) -> WorkDispatch:
        environment, agent_id = self._registry.resolve_for_agent(
            work.launch_spec.target_environment_ref,
            work.envelope.project_id,
            preferred_agent,
        )
        identity_ref = (
            work.launch_spec.runtime_identity_ref or environment.runtime_identity_ref
        )
        if (
            identity_ref.startswith(EXCHANGE_SCHEME + ":")
            and work.launch_spec.execution_mode is not ExecutionMode.LOCAL_POD
        ):
            # Exchanged credentials are delivered as files to a local run; a
            # managed runtime would be handed the run's token instead.
            raise ValueError(
                "{} identities deliver credentials to LOCAL_POD runs only".format(EXCHANGE_SCHEME)
            )
        identity_lease = self._identity_broker.mint(
            IdentityRequest(
                identity_ref=identity_ref,
                target_environment_id=environment.environment_id,
                project_id=work.envelope.project_id,
                agent_id=agent_id,
                job_id=work.job_id,
                run_id=work.schedule_instance_id,
                attempt_id=work.attempt_id,
            ),
            authorizer=lambda request: self._registry.is_identity_granted(
                request.target_environment_id,
                request.project_id,
                request.identity_ref,
            ),
        )
        # The lease's audit handle is a hash of the credential handle, so it can
        # be logged: it ties this dispatch to the identity it was issued
        # without putting a role name, a Vault path or a wrapping token in the
        # log. It is the only record of which identity a dispatch carried.
        LOGGER.info(
            "identity lease issued",
            extra={
                "service": "master-dispatcher",
                "message_id": work.envelope.message_id,
                "project_id": work.envelope.project_id,
                "target_environment_id": environment.environment_id,
                "agent_id": agent_id,
                "identity_provider": identity_lease.provider,
                "identity_audit_handle": identity_lease.audit_handle,
                "identity_expires_at": identity_lease.expires_at.isoformat(),
            },
        )
        resolved = replace(
            work,
            envelope=replace(work.envelope, target=agent_id),
            launch_spec=replace(
                work.launch_spec,
                runtime_identity_ref=identity_lease.credential_handle,
            ),
        )
        topic = TopicNames.work(resolved.envelope.tenant_id, resolved.envelope.project_id)
        value = self._codec.encode(resolved)
        if self._workload_meter is not None:
            self._workload_meter.reserve(
                resolved.envelope.project_id,
                resolved.envelope.message_id,
                resolved.envelope.timestamp,
            )
        if self._outbox is None:
            self._bus.publish(topic, resolved.envelope.project_id, value)
        else:
            self._outbox.enqueue(DispatchRecord(
                dispatch_id=resolved.envelope.message_id,
                project_id=resolved.envelope.project_id,
                topic=topic,
                key=resolved.envelope.project_id,
                value=value,
                created_at=resolved.envelope.timestamp,
            ))
        return resolved
