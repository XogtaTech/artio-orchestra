from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from artio_orchestra_agent import DriverResult, LocalCommandDriver, OutcomeReporter, WorkConsumer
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
from artio_orchestra_kafka import (
    ConsumerRetryCoordinator,
    ConsumerRetrySettings,
    InMemoryBus,
    TopicNames,
)
from artio_orchestra_kafka.postgres_retry import PostgresConsumerRetryStore
from artio_orchestra_master import (
    Dispatcher,
    EnvironmentKind,
    PostgresEnvironmentRegistry,
    OutcomeConsumer,
    TargetEnvironment,
)


REPOSITORY_ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 7, 28, 14, 0, tzinfo=timezone.utc)


def test_local_job_dispatches_executes_and_releases_downstream_signal(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    registry.register(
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
    received_tail = []

    def run_job(command, environment, timeout, extra_attributes):
        received_tail.append(extra_attributes)
        assert command == ["python", "-m", "ledger"]
        assert environment == {"MODE": "prod"}
        assert timeout == 300
        return DriverResult(
            exit_code=0,
            extra_attributes=b'{"row_count":2400}',
            outputs={"ledger_date": "2026-07-28"},
            artifact_refs=["s3://finance/ledger/2026-07-28.parquet"],
            metrics={"rows": 2400.0},
            downstream_signals=["ledger.ready"],
        )

    dispatcher = Dispatcher(registry, bus, codec)
    resolved = dispatcher.dispatch(work_request())
    reporter = OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta")
    agent = WorkConsumer(
        agent_id="finance-agent-a",
        tenant_id="xogta",
        project_id="finance",
        bus=bus,
        codec=codec,
        driver=LocalCommandDriver(run_job),
        reporter=reporter,
    )
    master = OutcomeConsumer("xogta", bus, codec)

    final_from_agent = agent.process_once()
    progress_at_master = master.process_once()
    final_at_master = master.process_once()

    assert resolved.envelope.target == "finance-agent-a"
    assert resolved.launch_spec.runtime_identity_ref == "irsa:finance-runner"
    assert received_tail == [b'{"ledger_date":"2026-07-28"}']
    assert progress_at_master is not None
    assert progress_at_master.status is OutcomeStatus.RUNNING
    assert final_from_agent is not None
    assert final_at_master == final_from_agent
    assert final_at_master.status is OutcomeStatus.SUCCESS
    assert final_at_master.exit_code == 0
    assert final_at_master.envelope.extra_attributes == b'{"row_count":2400}'
    assert final_at_master.envelope.correlation_id == resolved.envelope.message_id
    state = master.runs[resolved.envelope.message_id]
    assert len(state.outcomes) == 2
    assert state.downstream_signals == ["ledger.ready"]
    assert master.process_once() is None
    assert agent.process_once() is None


def test_agent_quarantines_malformed_work_without_running_driver() -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    bus.publish(TopicNames.work("xogta", "finance"), "finance", b"not-avro")

    def must_not_run(*args):
        raise AssertionError("malformed work must not run")

    agent = WorkConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec,
        LocalCommandDriver(must_not_run), OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
    )

    assert agent.process_once() is None
    record = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    assert codec.decode_dead_letter(record.value).payload == b"not-avro"
    assert agent.process_once() is None


def test_agent_quarantines_work_after_retry_budget_is_exhausted(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    registry.register(
        TargetEnvironment(
            environment_id="prod-eks", name="Finance production",
            kind=EnvironmentKind.K8S_CLUSTER, project_id="finance",
            region="us-east-1", runtime_identity_ref="irsa:finance-runner",
            serving_agents=("finance-agent-a",),
        )
    )
    resolved = Dispatcher(registry, bus, codec).dispatch(work_request())

    def fail_job(*args):
        raise RuntimeError("runtime unavailable")

    retry_store = PostgresConsumerRetryStore(postgres_dsn)
    retries = ConsumerRetryCoordinator(
        retry_store, ConsumerRetrySettings(max_attempts=1)
    )
    agent = WorkConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec,
        LocalCommandDriver(fail_job), OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        retry_coordinator=retries,
    )

    assert agent.process_once() is None

    dead_letter_record = bus.poll(TopicNames.dead_letters("xogta"), "inspection")
    dead_letter = codec.decode_dead_letter(dead_letter_record.value)
    assert dead_letter.payload == codec.encode(resolved)
    assert dead_letter.error_type == "ConsumerRetriesExhausted"
    source = bus.poll(TopicNames.work("xogta", "finance"), "inspection")
    assert retry_store.get(source, "artio-orchestra-agent-finance-agent-a").status == "COMPLETED"
    assert bus.poll(source.topic, "artio-orchestra-agent-finance-agent-a") is None


def work_request() -> WorkDispatch:
    return WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=NOW,
            source="master.scheduler",
            target="unresolved",
            project_id="finance",
            tenant_id="xogta",
            extra_attributes=b'{"ledger_date":"2026-07-28"}',
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        retries=2,
        timeout_seconds=300,
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:2026.07",
            command=["python", "-m", "ledger"],
            env={"MODE": "prod"},
        ),
        trigger_context=TriggerContext(
            trigger_type=TriggerType.TIME,
            triggered_at=NOW,
            scheduled_for=NOW,
            details={"calendar": "us-business-days"},
        ),
    )


def test_agent_goes_on_after_a_governed_job_leaves_no_evidence(tmp_path) -> None:
    from artio_orchestra_agent.governance import GovernanceHandoffManager
    from tests.unit.test_governance_handoff import governed_plan

    bus = InMemoryBus()
    codec = ContractCodec(REPOSITORY_ROOT)
    ran = []

    def run_job(command, environment, timeout, extra_attributes):
        ran.append(command)
        return DriverResult(exit_code=0)

    agent = WorkConsumer(
        agent_id="finance-agent-a", tenant_id="xogta", project_id="finance", bus=bus, codec=codec,
        driver=LocalCommandDriver(run_job, governance=GovernanceHandoffManager(tmp_path)),
        reporter=OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
    )
    for extra in (governed_plan().extra_attributes, b""):
        work = work_request()
        bus.publish(TopicNames.work("xogta", "finance"), "finance", codec.encode(replace(
            work, launch_spec=replace(work.launch_spec, runtime_identity_ref="irsa:finance-runner"), envelope=replace(
                work.envelope, message_id=str(uuid4()), target="finance-agent-a", extra_attributes=extra),
        )))

    # Neither raises, and the first is not run again.
    assert agent.process_once().status is OutcomeStatus.COMMITTED_PENDING
    assert agent.process_once().status is OutcomeStatus.SUCCESS
    assert agent.process_once() is None
    assert len(ran) == 2
