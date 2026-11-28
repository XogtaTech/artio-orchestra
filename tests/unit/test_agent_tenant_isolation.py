"""An agent runs its own tenant's work, and reports to its own tenant.

Tenant is the outermost isolation boundary in Artio Orchestra: every topic name begins
with it, and two customers on one bus are kept apart by nothing else. The
``Principal`` carries no tenant at all — identity is (subject, projects, roles)
— so a tenant id is never authenticated anywhere in the system. It travels as
a field inside messages, and the topic name is the whole of the boundary.

That makes the consumers' own checks load-bearing rather than decorative, and
they were applied to exactly the wrong command. ``CancellationConsumer``
verified that an arriving command's tenant matched its own and refused it
otherwise; ``WorkConsumer`` — which does not stop a job but *starts* one, with
the agent's credentials, inside the agent's network — checked the project
(against the record key) and the target agent id, and never the tenant.

The consequence is not only that foreign work runs. ``OutcomeReporter``
addressed the outcome topic as ``TopicNames.outcomes(work.envelope.tenant_id)``
— the tenant named in the message it was handed. So a dispatch bearing a
foreign tenant made an agent run a job in its own environment and then deliver
the result — ``error``, ``outputs``, ``metrics``, ``artifact_refs``,
``produced_datasets`` — to the foreign tenant's outcome topic. A field chosen
by whoever wrote the message decided where that message's answer was sent.
"""

from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

from artio_orchestra_agent import DriverRegistry, DriverResult, OutcomeReporter, WorkConsumer
from artio_orchestra_agent.drivers import LocalCommandDriver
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


ROOT = Path(__file__).parents[2]
NOW = datetime(2026, 9, 9, 13, 0, tzinfo=timezone.utc)

OURS = "xogta"
THEIRS = "rival"
PROJECT = "finance"
AGENT = "finance-agent-a"


class RecordingDriver:
    """Runs anything it is given and remembers that it did."""

    SUPPORTED_RUNTIMES = frozenset({RuntimeType.PYTHON})

    def __init__(self) -> None:
        self.runs = []

    @property
    def runtime_types(self):
        return self.SUPPORTED_RUNTIMES

    def advance(self, plan) -> DriverResult:
        self.runs.append(plan.message_id)
        return DriverResult(exit_code=0, outputs={"stdout": "ledger totals"})

    def cancel(self, message_id: str) -> None:
        return None


def work_request(tenant_id: str) -> WorkDispatch:
    return WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=NOW,
            source="master.scheduler",
            target=AGENT,
            project_id=PROJECT,
            tenant_id=tenant_id,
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
            image="registry.example/ledger:2026.09",
            command=["python", "-m", "ledger"],
            runtime_identity_ref="irsa:finance",
        ),
        trigger_context=TriggerContext(
            trigger_type=TriggerType.TIME, triggered_at=NOW, scheduled_for=NOW
        ),
    )


def build(bus, driver) -> WorkConsumer:
    codec = ContractCodec(ROOT)
    registry = DriverRegistry()
    registry.register(driver.runtime_types, driver)
    return WorkConsumer(
        AGENT, OURS, PROJECT, bus, codec, LocalCommandDriver(),
        OutcomeReporter(AGENT, bus, codec, tenant_id=OURS),
        driver_registry=registry,
    )


def test_an_agent_refuses_work_belonging_to_another_tenant() -> None:
    """A dispatch naming a foreign tenant is quarantined, not executed.

    It is delivered on this agent's *own* work topic, so the topic name has
    already been satisfied and the message's own claim about itself is all
    that is left to check. The record key matches the project and the target
    matches the agent, so every check that existed passes.
    """
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    driver = RecordingDriver()
    consumer = build(bus, driver)

    bus.publish(
        TopicNames.work(OURS, PROJECT), PROJECT, codec.encode(work_request(THEIRS))
    )
    outcome = consumer.process_once()

    assert outcome is None
    assert driver.runs == [], (
        "the agent ran a job for tenant {!r} because the dispatch said so; the "
        "tenant in a message is a claim, not a credential".format(THEIRS)
    )
    assert bus._records.get(TopicNames.outcomes(THEIRS)) is None, (
        "the result of a job run with this tenant's credentials was published to "
        "{!r}'s outcome topic".format(THEIRS)
    )
    quarantined = bus._records.get(TopicNames.dead_letters(OURS)) or []
    assert len(quarantined) == 1, "a refused dispatch belongs in our own dead letters"


def test_an_agent_runs_and_reports_its_own_tenants_work() -> None:
    """The positive half: the check refuses the foreign case and only that.

    Without this, an agent that refused every dispatch would satisfy the test
    above perfectly.
    """
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    driver = RecordingDriver()
    consumer = build(bus, driver)

    work = work_request(OURS)
    bus.publish(TopicNames.work(OURS, PROJECT), PROJECT, codec.encode(work))
    outcome = consumer.process_once()

    assert outcome is not None
    assert driver.runs == [work.envelope.message_id]
    assert bus._records.get(TopicNames.outcomes(OURS)), "our own outcome must be reported"


def test_the_outcome_goes_to_our_tenant_whatever_the_message_says() -> None:
    """The reporter addresses its own tenant, not the one it was handed.

    Separate from the consumer's refusal on purpose. Routing derived from
    message content is the defect; a caller that reaches the reporter by any
    other path — a future code path, a driver, a retry — must not be able to
    redirect an outcome by naming a tenant.
    """
    bus = InMemoryBus()
    codec = ContractCodec(ROOT)
    reporter = OutcomeReporter(AGENT, bus, codec, tenant_id=OURS)

    outcome = reporter.final(
        work_request(THEIRS), "run-1", NOW, NOW, DriverResult(exit_code=0)
    )

    assert bus._records.get(TopicNames.outcomes(THEIRS)) is None
    assert bus._records.get(TopicNames.outcomes(OURS))
    assert outcome.envelope.tenant_id == OURS
