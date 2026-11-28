from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from artio_orchestra_agent import (
    DriverRegistry,
    DriverResult,
    LocalCommandDriver,
    ManagedServiceDriver,
    OutcomeReporter,
    RemoteStatus,
    WorkConsumer,
)
from artio_orchestra_agent.execution_store import SQLiteExecutionStore
from artio_orchestra_core import (
    ContractCodec,
    Envelope,
    ExecutionMode,
    LaunchSpec,
    MessageType,
    OutcomeStatus,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_master import OutcomeConsumer


REPOSITORY_ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 7, 28, 21, 0, tzinfo=timezone.utc)


class RemoteClient:
    def __init__(self) -> None:
        self.statuses = [RemoteStatus.RUNNING, RemoteStatus.SUCCEEDED]
        self.submissions = 0

    def submit(self, target_ref, identity_ref, extra_attributes, request_id=""):
        self.submissions += 1
        assert target_ref == {"workspace": "finance", "job_id": "daily-ledger"}
        assert identity_ref == "irsa:ledger-runner"
        assert extra_attributes == b'{"date":"2026-07-28"}'
        return "databricks-run-42"

    def poll_status(self, handle):
        assert handle == "databricks-run-42"
        return self.statuses.pop(0)

    def fetch_result(self, handle):
        return DriverResult(
            exit_code=0,
            outputs={"remote_run_id": handle},
            downstream_signals=["ledger.ready"],
        )

    def cancel(self, handle):
        raise AssertionError("successful run must not be cancelled")


def test_remote_work_resumes_without_resubmission_and_acknowledges_on_completion() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    work = remote_work()
    bus.publish(
        TopicNames.work("xogta", "finance"),
        "finance",
        codec.encode(work),
    )
    client = RemoteClient()
    remote = ManagedServiceDriver({RuntimeType.DATABRICKS: client})
    drivers = DriverRegistry()
    drivers.register(remote.runtime_types, remote)
    reporter = OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta")
    agent = WorkConsumer(
        agent_id="finance-agent-a",
        tenant_id="xogta",
        project_id="finance",
        bus=bus,
        codec=codec,
        driver=LocalCommandDriver(),
        reporter=reporter,
        driver_registry=drivers,
    )
    master = OutcomeConsumer("xogta", bus, codec)

    assert agent.process_once() is None
    progress = master.process_once()
    assert progress is not None
    assert progress.status is OutcomeStatus.RUNNING
    assert master.process_once() is None

    final_from_agent = agent.process_once()
    final_at_master = master.process_once()

    assert final_from_agent is not None
    assert final_at_master == final_from_agent
    assert final_at_master.status is OutcomeStatus.SUCCESS
    assert final_at_master.exit_code == 0
    assert final_at_master.run_id == progress.run_id
    assert final_at_master.downstream_signals == ["ledger.ready"]
    assert client.submissions == 1
    assert agent.process_once() is None


def test_completed_remote_work_is_acknowledged_after_agent_restart(tmp_path) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    work = remote_work()
    bus.publish(TopicNames.work("xogta", "finance"), "finance", codec.encode(work))
    store = SQLiteExecutionStore(tmp_path / "agent.db")
    store.start(work.envelope.message_id, "run-1", RuntimeType.DATABRICKS, NOW)
    store.complete(work.envelope.message_id, NOW)
    agent = WorkConsumer(
        agent_id="finance-agent-a",
        tenant_id="xogta",
        project_id="finance",
        bus=bus,
        codec=codec,
        driver=LocalCommandDriver(),
        reporter=OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        execution_store=store,
    )

    assert agent.process_once() is None
    assert agent.process_once() is None


def test_agent_restart_restores_run_and_remote_handle_without_resubmission(tmp_path) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    work = remote_work()
    bus.publish(TopicNames.work("xogta", "finance"), "finance", codec.encode(work))
    database = tmp_path / "agent.db"
    client = RemoteClient()

    first_store = SQLiteExecutionStore(database)
    first_remote = ManagedServiceDriver({RuntimeType.DATABRICKS: client}, first_store)
    first_drivers = DriverRegistry()
    first_drivers.register(first_remote.runtime_types, first_remote)
    first_agent = WorkConsumer(
        agent_id="finance-agent-a",
        tenant_id="xogta",
        project_id="finance",
        bus=bus,
        codec=codec,
        driver=LocalCommandDriver(),
        reporter=OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=first_drivers,
        execution_store=first_store,
    )
    master = OutcomeConsumer("xogta", bus, codec)

    assert first_agent.process_once() is None
    progress = master.process_once()
    assert progress is not None
    first_store.close()

    second_store = SQLiteExecutionStore(database)
    second_remote = ManagedServiceDriver({RuntimeType.DATABRICKS: client}, second_store)
    second_drivers = DriverRegistry()
    second_drivers.register(second_remote.runtime_types, second_remote)
    second_agent = WorkConsumer(
        agent_id="finance-agent-a",
        tenant_id="xogta",
        project_id="finance",
        bus=bus,
        codec=codec,
        driver=LocalCommandDriver(),
        reporter=OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=second_drivers,
        execution_store=second_store,
    )

    final = second_agent.process_once()
    master.process_once()
    final_at_master = master.process_once()

    assert final is not None
    assert final_at_master == final
    assert final.run_id == progress.run_id
    assert client.submissions == 1
    assert second_store.get(work.envelope.message_id).status == "COMPLETED"


def remote_work() -> WorkDispatch:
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
            extra_attributes=b'{"date":"2026-07-28"}',
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.DATABRICKS,
            target_environment_ref="finance-cloud",
            execution_mode=ExecutionMode.REMOTE,
            target_ref={"workspace": "finance", "job_id": "daily-ledger"},
            runtime_identity_ref="irsa:ledger-runner",
        ),
        trigger_context=TriggerContext(trigger_type=TriggerType.EVENT, triggered_at=NOW),
    )
