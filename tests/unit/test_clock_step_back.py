"""An outcome whose wall clock stepped back between start and end is still reported.

The Agent takes an execution's start and end from this machine's wall clock,
which can step backwards between them: NTP, or a VM resynchronising with its
host (WSL does this under load). The outcome model refuses an end before the
start, and that refusal escaped the Agent's loop and stopped the process. On
the platform demo it stranded 106 queued EHR pipelines behind one CSV load
whose clock had moved back a third of a second.
"""

from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

from artio_orchestra_agent import DriverResult, OutcomeReporter
from artio_orchestra_core import (
    CancelExecution,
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


ROOT = Path(__file__).parents[2]
STARTED = datetime(2026, 12, 6, 3, 41, 17, 803000, tzinfo=timezone.utc)
ENDED_EARLIER = STARTED - timedelta(milliseconds=326)


def dispatch() -> WorkDispatch:
    return WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=STARTED,
            source="master.scheduler",
            target="finance-agent-a",
            project_id="finance",
            tenant_id="xogta",
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="ehr-jsl-encounter",
        job_type="batch",
        retries=0,
        timeout_seconds=300,
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="local",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="registry.example/ingest:2026.12",
            command=["artio-run"],
            runtime_identity_ref="irsa:finance",
        ),
        trigger_context=TriggerContext(
            trigger_type=TriggerType.TIME, triggered_at=STARTED, scheduled_for=STARTED
        ),
    )


def reporter(bus) -> OutcomeReporter:
    return OutcomeReporter("finance-agent-a", bus, ContractCodec(ROOT), tenant_id="xogta")


def test_final_outcome_after_the_clock_stepped_back_is_published_not_raised() -> None:
    bus = InMemoryBus()

    outcome = reporter(bus).final(
        dispatch(), "run-1", STARTED, ENDED_EARLIER, DriverResult(exit_code=0),
    )

    assert outcome.status is OutcomeStatus.SUCCESS
    assert outcome.ended_at == STARTED
    assert outcome.duration_ms == 0
    assert bus.poll(TopicNames.outcomes("xogta"), "master.outcome-consumer") is not None


def test_cancellation_after_the_clock_stepped_back_is_published_not_raised() -> None:
    bus = InMemoryBus()
    command = CancelExecution(
        command_id=str(uuid4()),
        target_message_id=str(uuid4()),
        tenant_id="xogta",
        project_id="finance",
        target_agent_id="finance-agent-a",
        job_id="ehr-jsl-encounter",
        run_id="run-1",
        requested_by="operator",
        requested_at=STARTED,
        reason="operator asked",
    )

    outcome = reporter(bus).cancelled(command, STARTED, ENDED_EARLIER)

    assert outcome.ended_at == STARTED
    assert outcome.duration_ms == 0
