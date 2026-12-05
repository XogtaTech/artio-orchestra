"""Resumable executions must finish without a redelivered Kafka record.

``InMemoryBus.poll`` returns the same record until it is acknowledged, which
hides a real broker's behaviour: a consumer holding its partition is handed each
record once, and an uncommitted offset is only replayed after a rebalance or
restart. A deferred execution that reported progress and returned ``None`` would
therefore never be advanced again. These tests pin the agent's own advancement
loop by delivering each record exactly once.
"""

from datetime import datetime, timezone
from pathlib import Path
from typing import Optional
from uuid import uuid4

from artio_orchestra_agent import (
    DriverRegistry,
    DriverResult,
    LocalResourceManager,
    OutcomeReporter,
    PreemptionNotice,
    PostgresExecutionStore,
    WorkConsumer,
)
from artio_orchestra_agent.drivers import LocalCommandDriver
from artio_orchestra_core import (
    ContractCodec,
    CapacityClass,
    Envelope,
    ExecutionMode,
    LaunchSpec,
    MessageType,
    OutcomeStatus,
    RuntimeType,
    RuntimeResources,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)
from artio_orchestra_kafka import InMemoryBus, TopicNames


ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)


class SingleDeliveryBus:
    """Kafka-shaped bus that hands every record to a consumer group once."""

    def __init__(self) -> None:
        self._inner = InMemoryBus()
        self._delivered = set()
        self.acknowledged = []

    def publish(self, topic: str, key: str, value: bytes):
        return self._inner.publish(topic, key, value)

    def poll(self, topic: str, consumer_group: str):
        record = self._inner.poll(topic, consumer_group)
        if record is None:
            return None
        identity = (topic, consumer_group, record.offset)
        if identity in self._delivered:
            return None
        self._delivered.add(identity)
        return record

    def acknowledge(self, record, consumer_group: str) -> None:
        self.acknowledged.append(record.offset)
        self._inner.acknowledge(record, consumer_group)


class DeferredDriver:
    """Reports progress for a number of cycles before finishing."""

    SUPPORTED_RUNTIMES = frozenset({RuntimeType.PYTHON})

    def __init__(self, cycles: int) -> None:
        self._remaining = cycles
        self.advances = 0

    @property
    def runtime_types(self):
        return self.SUPPORTED_RUNTIMES

    def advance(self, plan) -> Optional[DriverResult]:
        self.advances += 1
        if self._remaining > 0:
            self._remaining -= 1
            return None
        return DriverResult(exit_code=0, outputs={"stdout": "done"})

    def cancel(self, message_id: str) -> None:
        return None


class PreemptingCheckpointDriver:
    SUPPORTED_RUNTIMES = frozenset({RuntimeType.PYTHON})

    def __init__(self) -> None:
        self.advanced_pools = []
        self.resumed = []

    @property
    def runtime_types(self):
        return self.SUPPORTED_RUNTIMES

    def advance(self, plan) -> Optional[DriverResult]:
        self.advanced_pools.append(plan.resources.pool)
        return DriverResult(
            exit_code=143,
            preemption=PreemptionNotice(reason="provider-reclaim"),
        )

    def checkpoint(self, plan) -> Optional[str]:
        return "s3://checkpoints/{}/42".format(plan.message_id)

    def resume(self, plan, checkpoint_ref: str) -> Optional[DriverResult]:
        self.resumed.append((plan.resources.pool, checkpoint_ref))
        return DriverResult(exit_code=0, outputs={"stdout": "resumed"})

    def cancel(self, message_id: str) -> None:
        return None


def work_request() -> WorkDispatch:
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
        retries=0,
        timeout_seconds=300,
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ledger:2026.07",
            command=["python", "-m", "ledger"],
            runtime_identity_ref="irsa:finance",
        ),
        trigger_context=TriggerContext(
            trigger_type=TriggerType.TIME,
            triggered_at=NOW,
            scheduled_for=NOW,
        ),
    )


def build(bus, driver) -> WorkConsumer:
    codec = ContractCodec(ROOT)
    registry = DriverRegistry()
    registry.register(driver.runtime_types, driver)
    return WorkConsumer(
        "finance-agent-a",
        "xogta",
        "finance",
        bus,
        codec,
        LocalCommandDriver(),
        OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=registry,
    )


def test_deferred_execution_completes_without_record_redelivery() -> None:
    bus = SingleDeliveryBus()
    codec = ContractCodec(ROOT)
    driver = DeferredDriver(cycles=2)
    consumer = build(bus, driver)
    work = work_request()
    bus.publish(TopicNames.work("xogta", "finance"), "finance", codec.encode(work))

    # The record arrives once and the execution is still running.
    assert consumer.process_once() is None
    # Later cycles see no new record at all, yet must still drive the execution.
    assert consumer.process_once() is None
    outcome = consumer.process_once()

    assert outcome is not None
    assert outcome.status is OutcomeStatus.SUCCESS
    assert outcome.exit_code == 0
    assert driver.advances == 3
    assert bus.acknowledged == [0]


def test_completed_execution_is_acknowledged_exactly_once() -> None:
    bus = SingleDeliveryBus()
    codec = ContractCodec(ROOT)
    consumer = build(bus, DeferredDriver(cycles=1))
    bus.publish(TopicNames.work("xogta", "finance"), "finance", codec.encode(work_request()))

    assert consumer.process_once() is None
    assert consumer.process_once() is not None
    # Nothing is left in flight, so further cycles are inert.
    assert consumer.process_once() is None
    assert bus.acknowledged == [0]


def test_progress_is_reported_before_the_terminal_outcome() -> None:
    bus = SingleDeliveryBus()
    codec = ContractCodec(ROOT)
    consumer = build(bus, DeferredDriver(cycles=1))
    bus.publish(TopicNames.work("xogta", "finance"), "finance", codec.encode(work_request()))

    consumer.process_once()
    progress = bus.poll(TopicNames.outcomes("xogta"), "inspection")
    assert progress is not None
    assert codec.decode_outcome(progress.value).status is OutcomeStatus.RUNNING
    bus.acknowledge(progress, "inspection")

    consumer.process_once()
    final = bus.poll(TopicNames.outcomes("xogta"), "inspection")
    assert final is not None
    assert codec.decode_outcome(final.value).status is OutcomeStatus.SUCCESS


def test_spot_preemption_checkpoints_and_falls_back_without_acknowledging_early(postgres_dsn) -> None:
    bus = SingleDeliveryBus()
    codec = ContractCodec(ROOT)
    driver = PreemptingCheckpointDriver()
    registry = DriverRegistry()
    registry.register(driver.runtime_types, driver)
    store = PostgresExecutionStore(postgres_dsn)
    consumer = WorkConsumer(
        "finance-agent-a",
        "xogta",
        "finance",
        bus,
        codec,
        LocalCommandDriver(),
        OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=registry,
        execution_store=store,
        local_resources=LocalResourceManager({"spot": 1, "on-demand": 1}),
    )
    request = work_request()
    request = WorkDispatch(
        **{
            **request.__dict__,
            "launch_spec": LaunchSpec(
                **{
                    **request.launch_spec.__dict__,
                    "resources": RuntimeResources(
                        pool="spot",
                        capacity_class=CapacityClass.SPOT_FIRST,
                        fallback_pool="on-demand",
                        checkpoint_enabled=True,
                    ),
                }
            ),
        }
    )
    bus.publish(TopicNames.work("xogta", "finance"), "finance", codec.encode(request))

    assert consumer.process_once() is None
    preempted = store.get(request.envelope.message_id)
    assert bus.acknowledged == []
    assert preempted.preemption_count == 1
    assert preempted.resume_pool == "on-demand"

    outcome = consumer.process_once()

    assert outcome is not None
    assert outcome.status is OutcomeStatus.SUCCESS
    assert bus.acknowledged == [0]
    assert driver.advanced_pools == ["spot"]
    assert driver.resumed == [
        ("on-demand", "s3://checkpoints/{}/42".format(request.envelope.message_id))
    ]
    completed = store.get(request.envelope.message_id)
    assert completed.status == "COMPLETED"
    assert completed.selected_pool == "on-demand"


def test_preempted_dispatch_resumes_on_fallback_after_consumer_restart(postgres_dsn) -> None:
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    request = work_request()
    request = WorkDispatch(
        **{
            **request.__dict__,
            "launch_spec": LaunchSpec(
                **{
                    **request.launch_spec.__dict__,
                    "resources": RuntimeResources(
                        pool="spot",
                        capacity_class=CapacityClass.SPOT_FIRST,
                        fallback_pool="on-demand",
                        checkpoint_enabled=True,
                    ),
                }
            ),
        }
    )
    bus.publish(TopicNames.work("xogta", "finance"), "finance", codec.encode(request))

    first_driver = PreemptingCheckpointDriver()
    first_registry = DriverRegistry()
    first_registry.register(first_driver.runtime_types, first_driver)
    first_store = PostgresExecutionStore(postgres_dsn)
    first = WorkConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec, LocalCommandDriver(),
        OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=first_registry,
        execution_store=first_store,
        local_resources=LocalResourceManager({"spot": 1, "on-demand": 1}),
    )

    assert first.process_once() is None
    first_store.close()

    resumed_driver = PreemptingCheckpointDriver()
    resumed_registry = DriverRegistry()
    resumed_registry.register(resumed_driver.runtime_types, resumed_driver)
    reopened = PostgresExecutionStore(postgres_dsn)
    restarted = WorkConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec, LocalCommandDriver(),
        OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=resumed_registry,
        execution_store=reopened,
        local_resources=LocalResourceManager({"spot": 1, "on-demand": 1}),
    )

    outcome = restarted.process_once()

    assert outcome is not None
    assert outcome.status is OutcomeStatus.SUCCESS
    assert resumed_driver.advanced_pools == []
    assert resumed_driver.resumed == [
        ("on-demand", "s3://checkpoints/{}/42".format(request.envelope.message_id))
    ]
    completed = reopened.get(request.envelope.message_id)
    assert completed.status == "COMPLETED"
    assert completed.preemption_count == 1
