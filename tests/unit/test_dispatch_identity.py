from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from artio_orchestra_core import (
    ContractCodec,
    Envelope,
    ExecutionMode,
    LaunchSpec,
    MessageType,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_identity import workload_identity_broker
from artio_orchestra_master import (
    Dispatcher,
    EnvironmentKind,
    PostgresEnvironmentRegistry,
    TargetEnvironment,
)
from artio_orchestra_master.dispatch_outbox import PostgresDispatchOutbox
from artio_orchestra_master.metering import PostgresWorkloadMeter, WorkloadAllowanceExceeded


REPOSITORY_ROOT = Path(__file__).parents[2]


def work(identity_ref: str) -> WorkDispatch:
    now = datetime(2026, 7, 28, 17, 0, tzinfo=timezone.utc)
    return WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=now,
            source="master.scheduler",
            target="unresolved",
            project_id="finance",
            tenant_id="xogta",
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:latest",
            command=["python", "-m", "ledger"],
            runtime_identity_ref=identity_ref,
        ),
        trigger_context=TriggerContext(trigger_type=TriggerType.EVENT, triggered_at=now),
    )


@pytest.fixture
def environments(postgres_dsn) -> PostgresEnvironmentRegistry:
    result = PostgresEnvironmentRegistry(postgres_dsn)
    result.register(
        TargetEnvironment(
            environment_id="prod-eks",
            name="Finance production",
            kind=EnvironmentKind.K8S_CLUSTER,
            project_id="finance",
            region="us-east-1",
            runtime_identity_ref="irsa:finance-runner",
            serving_agents=("finance-agent-a",),
        )
    )
    return result


def test_dispatch_rejects_ungranted_job_identity_without_publishing(environments) -> None:
    bus = InMemoryBus()
    dispatcher = Dispatcher(environments, bus, ContractCodec(REPOSITORY_ROOT))

    with pytest.raises(PermissionError, match="not delegated"):
        dispatcher.dispatch(work("irsa:ledger-runner"))

    assert bus.poll(TopicNames.work("xogta", "finance"), "audit") is None
    environments.close()


def test_dispatch_uses_explicitly_granted_narrower_identity(environments) -> None:
    environments.grant_identity("prod-eks", "finance", "irsa:ledger-runner")
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    dispatcher = Dispatcher(environments, bus, codec)

    resolved = dispatcher.dispatch(work("irsa:ledger-runner"))
    record = bus.poll(TopicNames.work("xogta", "finance"), "audit")

    assert resolved.launch_spec.runtime_identity_ref == "irsa:ledger-runner"
    assert record is not None
    assert codec.decode_dispatch(record.value) == resolved
    environments.close()


def test_dispatch_can_enqueue_resolved_work_without_publishing(environments, postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    outbox = PostgresDispatchOutbox(postgres_dsn)
    dispatcher = Dispatcher(environments, bus, codec, outbox=outbox)

    resolved = dispatcher.dispatch(work("irsa:finance-runner"))

    assert bus.poll(TopicNames.work("xogta", "finance"), "audit") is None
    queued = outbox.get(resolved.envelope.message_id)
    assert queued.project_id == "finance"
    assert codec.decode_dispatch(queued.value) == resolved
    environments.close()


def test_dispatch_enforces_orchestrated_workload_allowance(environments, postgres_dsn) -> None:
    bus = InMemoryBus()
    meter = PostgresWorkloadMeter(postgres_dsn)
    meter.set_allowance("finance", 0)
    dispatcher = Dispatcher(
        environments,
        bus,
        ContractCodec(REPOSITORY_ROOT),
        workload_meter=meter,
    )

    with pytest.raises(WorkloadAllowanceExceeded, match="exhausted 0"):
        dispatcher.dispatch(work("irsa:finance-runner"))

    assert bus.poll(TopicNames.work("xogta", "finance"), "audit") is None
    environments.close()


def test_dispatch_publishes_only_vault_wrapping_handle(environments) -> None:
    class VaultClient:
        def read(self, *, path, wrap_ttl):
            assert (path, wrap_ttl) == ("database/creds/finance", "900s")
            return {
                "wrap_info": {
                    "token": "one-time-token",
                    "ttl": 300,
                    "creation_path": path,
                }
            }

    identity_ref = "vault:database/creds/finance"
    environments.grant_identity("prod-eks", "finance", identity_ref)
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    dispatcher = Dispatcher(
        environments,
        bus,
        codec,
        identity_broker=workload_identity_broker(vault_client=VaultClient()),
    )

    resolved = dispatcher.dispatch(work(identity_ref))
    record = bus.poll(TopicNames.work("xogta", "finance"), "audit")

    assert resolved.launch_spec.runtime_identity_ref == "vault-wrap:one-time-token"
    assert record is not None
    encoded = codec.decode_dispatch(record.value)
    assert encoded.launch_spec.runtime_identity_ref == "vault-wrap:one-time-token"
    assert "database/creds" not in record.value.decode("latin1")
    environments.close()


def test_dispatch_logs_the_lease_audit_handle_not_the_credential(environments, caplog) -> None:
    class VaultClient:
        def read(self, *, path, wrap_ttl):
            return {"wrap_info": {"token": "one-time-token", "ttl": 300, "creation_path": path}}

    identity_ref = "vault:database/creds/finance"
    environments.grant_identity("prod-eks", "finance", identity_ref)
    dispatcher = Dispatcher(
        environments,
        InMemoryBus(),
        ContractCodec(REPOSITORY_ROOT),
        identity_broker=workload_identity_broker(vault_client=VaultClient()),
    )

    with caplog.at_level("INFO", logger="artio-orchestra.master.dispatcher"):
        resolved = dispatcher.dispatch(work(identity_ref))

    issued = [r for r in caplog.records if r.getMessage() == "identity lease issued"]
    assert len(issued) == 1
    record = issued[0]
    assert record.message_id == resolved.envelope.message_id
    assert record.agent_id == "finance-agent-a"
    assert record.identity_audit_handle.startswith(record.identity_provider + ":")
    for value in vars(record).values():
        assert "one-time-token" not in str(value)
        assert "database/creds" not in str(value)
    environments.close()
