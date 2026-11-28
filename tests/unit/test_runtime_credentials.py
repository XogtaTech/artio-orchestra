import json
import stat
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from artio_orchestra_agent import (
    DriverRegistry,
    DriverResult,
    GenericDagInterpreter,
    LocalCommandDriver,
    OutcomeReporter,
    VaultFileCredentialSessionFactory,
    WorkConsumer,
)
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
from artio_orchestra_identity import VaultCredentials
from artio_orchestra_kafka import InMemoryBus, TopicNames


REPOSITORY_ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 7, 29, 16, 0, tzinfo=timezone.utc)


class FakeResolver:
    def __init__(self, data=None) -> None:
        self.data = data or {"username": "v-finance", "password": "dynamic"}
        self.unwrapped = []
        self.revoked = []

    def unwrap(self, handle):
        self.unwrapped.append(handle)
        return VaultCredentials(
            lease_id="database/creds/finance/lease-1",
            data=self.data,
            lease_duration_seconds=300,
            renewable=True,
        )

    def revoke(self, credentials):
        self.revoked.append(credentials.lease_id)


def execution_plan(identity_ref="vault-wrap:one-time-token"):
    return GenericDagInterpreter().interpret(work(identity_ref))


def work(identity_ref="vault-wrap:one-time-token") -> WorkDispatch:
    return WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=NOW,
            source="master.scheduler",
            target="finance-agent-a",
            project_id="finance",
            tenant_id="xogta",
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="onprem-prod",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:latest",
            command=["python", "ledger.py"],
            env={"MODE": "prod"},
            runtime_identity_ref=identity_ref,
        ),
        trigger_context=TriggerContext(
            trigger_type=TriggerType.EVENT,
            triggered_at=NOW,
        ),
    )


def test_vault_file_session_uses_private_file_and_revokes(tmp_path) -> None:
    resolver = FakeResolver()
    factory = VaultFileCredentialSessionFactory(resolver, root=tmp_path)

    session = factory.open(execution_plan())

    assert session is not None
    credential_file = Path(session.plan.environment["ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE"])
    assert json.loads(credential_file.read_text()) == resolver.data
    assert stat.S_IMODE(credential_file.stat().st_mode) == 0o600
    assert stat.S_IMODE(credential_file.parent.stat().st_mode) == 0o700
    assert "ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE" not in execution_plan().environment
    session.close()
    session.close()
    assert not credential_file.exists()
    assert resolver.revoked == ["database/creds/finance/lease-1"]


def test_vault_file_session_cleans_up_serialization_failure(tmp_path) -> None:
    resolver = FakeResolver(data={"unsupported": object()})
    factory = VaultFileCredentialSessionFactory(resolver, root=tmp_path)

    with pytest.raises(TypeError):
        factory.open(execution_plan())

    assert resolver.revoked == ["database/creds/finance/lease-1"]
    assert list(tmp_path.iterdir()) == []


def test_vault_file_session_ignores_native_identity_and_rejects_remote(tmp_path) -> None:
    resolver = FakeResolver()
    factory = VaultFileCredentialSessionFactory(resolver, root=tmp_path)

    assert factory.open(execution_plan("irsa:finance")) is None
    remote = replace(execution_plan(), execution_mode=ExecutionMode.REMOTE)
    with pytest.raises(ValueError, match="LOCAL_POD"):
        factory.open(remote)
    assert resolver.unwrapped == []


@pytest.mark.parametrize("driver_fails", [False, True])
def test_consumer_revokes_and_deletes_vault_credentials(
    tmp_path, driver_fails
) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    dispatched = work()
    bus.publish(
        TopicNames.work("xogta", "finance"),
        "finance",
        codec.encode(dispatched),
    )
    resolver = FakeResolver()

    def run_job(command, environment, timeout, extra_attributes):
        credential_file = Path(environment["ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE"])
        assert json.loads(credential_file.read_text()) == resolver.data
        if driver_fails:
            raise RuntimeError("job failed")
        return DriverResult(exit_code=0)

    consumer = WorkConsumer(
        agent_id="finance-agent-a",
        tenant_id="xogta",
        project_id="finance",
        bus=bus,
        codec=codec,
        driver=LocalCommandDriver(run_job),
        reporter=OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        credential_sessions=VaultFileCredentialSessionFactory(
            resolver, root=tmp_path
        ),
    )

    if driver_fails:
        with pytest.raises(RuntimeError, match="job failed"):
            consumer.process_once()
    else:
        assert consumer.process_once() is not None

    assert resolver.unwrapped == ["vault-wrap:one-time-token"]
    assert resolver.revoked == ["database/creds/finance/lease-1"]
    assert list(tmp_path.iterdir()) == []


def test_consumer_retains_vault_session_across_resumable_polls(tmp_path) -> None:
    class ResumableDriver:
        def __init__(self) -> None:
            self.credential_files = []

        def advance(self, plan):
            credential_file = Path(
                plan.environment["ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE"]
            )
            assert credential_file.exists()
            self.credential_files.append(credential_file)
            if len(self.credential_files) == 1:
                return None
            return DriverResult(exit_code=0)

        def cancel(self, message_id):
            raise AssertionError("successful execution must not be cancelled")

    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    dispatched = work()
    bus.publish(
        TopicNames.work("xogta", "finance"),
        "finance",
        codec.encode(dispatched),
    )
    resolver = FakeResolver()
    driver = ResumableDriver()
    registry = DriverRegistry()
    registry.register((RuntimeType.PYTHON,), driver)
    consumer = WorkConsumer(
        agent_id="finance-agent-a",
        tenant_id="xogta",
        project_id="finance",
        bus=bus,
        codec=codec,
        driver=LocalCommandDriver(),
        reporter=OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=registry,
        credential_sessions=VaultFileCredentialSessionFactory(
            resolver, root=tmp_path
        ),
    )

    assert consumer.process_once() is None
    assert resolver.unwrapped == ["vault-wrap:one-time-token"]
    assert resolver.revoked == []
    assert consumer.process_once() is not None

    assert driver.credential_files[0] == driver.credential_files[1]
    assert not driver.credential_files[0].exists()
    assert resolver.revoked == ["database/creds/finance/lease-1"]
    assert list(tmp_path.iterdir()) == []


def test_consumer_cleans_vault_session_when_progress_reporting_fails(
    tmp_path,
) -> None:
    class FailingReporter:
        def progress(self, work, run_id, started_at):
            raise RuntimeError("progress unavailable")

    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    dispatched = work()
    bus.publish(
        TopicNames.work("xogta", "finance"),
        "finance",
        codec.encode(dispatched),
    )
    resolver = FakeResolver()
    consumer = WorkConsumer(
        agent_id="finance-agent-a",
        tenant_id="xogta",
        project_id="finance",
        bus=bus,
        codec=codec,
        driver=LocalCommandDriver(),
        reporter=FailingReporter(),
        credential_sessions=VaultFileCredentialSessionFactory(
            resolver, root=tmp_path
        ),
    )

    with pytest.raises(RuntimeError, match="progress unavailable"):
        consumer.process_once()

    assert resolver.revoked == ["database/creds/finance/lease-1"]
    assert list(tmp_path.iterdir()) == []