"""A run's vault workload token reaches the run it was minted for, whatever
released the run, and a refused token fails that one run, not the Agent.

The SP1 demo (v1.6.2) failed on its cron-scheduled reverse job: the Master
minted the token with run_id = the dispatch's schedule_instance_id, but the
dispatch codec dropped schedule_instance_id, attempt_id, attempt_number and
parent_attempt_id on decode, so the Agent re-derived a different run id from
the message id and refused the token. Manual runs happened to agree (their
run id *is* derived from the message id), scheduled runs and retries did not.
The refusal then propagated out of WorkConsumer.process_once and the Agent
exited.

Each case goes through the Master's own code path for that trigger (the
scheduler, manual run requests, the rerun action), the real Dispatcher with
an artio-vault identity broker, the Avro codec over a bus, and the Agent's
WorkConsumer verifying the token with the issuer's public key.
"""

import logging
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Optional
from uuid import uuid4

import pytest
from cryptography.hazmat.primitives.asymmetric import rsa

from artio_orchestra_agent import (
    DriverRegistry,
    DriverResult,
    LocalCommandDriver,
    LocalResourceManager,
    OutcomeReporter,
    PreemptionNotice,
    WorkConsumer,
    WorkloadTokenSessionFactory,
)
from artio_orchestra_agent import PostgresExecutionStore
from artio_orchestra_agent.runtime_credentials import InMemoryTokenReplayCache, WorkloadTokenVerifier
from artio_orchestra_calendar import CalendarRegistry
from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    CapacityClass,
    ContractCodec,
    ExecutionMode,
    JobAction,
    LaunchSpec,
    OutcomeStatus,
    RuntimeResources,
    RuntimeType,
    TriggerType,
    WorkDispatch,
)
from artio_orchestra_identity import (
    ExchangeConfiguration,
    ExchangeIdentityProvider,
    IdentityRequest,
    OidcTokenIssuer,
    workload_identity_broker,
)
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_master import (
    Dispatcher,
    EventTrigger,
    JobDefinition,
    MasterScheduler,
    ScheduledJob,
    SchedulerState,
    TimeTrigger,
)
from artio_orchestra_master.actions import RerunDispatcher
from artio_orchestra_master.scheduler_loop import ManualRunProcessor

REPOSITORY_ROOT = Path(__file__).parents[2]
# nosemgrep: python.cryptography.security.insufficient-rsa-key-size.insufficient-rsa-key-size -- test-only key; 2048-bit RSA is what the code under test signs with
KEY = rsa.generate_private_key(public_exponent=65537, key_size=2048)
ISSUER = "https://orchestra.example.com/oidc"
AGENT = "kyc-agent-a"
IDENTITY = "oidc-exchange:reveal-kyc-review"
TOPIC = TopicNames.work("xogta", "kyc")


class Environments:
    """The registry the Dispatcher resolves through: one environment, served
    by this Agent, with the identity granted."""

    def resolve_for_agent(self, environment_ref, project_id, preferred_agent=None):
        return SimpleNamespace(environment_id="prod-eks", runtime_identity_ref="irsa:kyc-runner"), AGENT

    def is_identity_granted(self, environment_id, project_id, identity_ref):
        return True


def broker():
    profiles = ExchangeConfiguration.parse({"profiles": {"reveal-kyc-review": {
        "provider": "artio-vault", "environments": ["prod-eks"], "projects": ["kyc"],
        "purpose": "kyc-review", "token_ttl_seconds": 600}}})
    return workload_identity_broker(
        exchange_provider=ExchangeIdentityProvider(profiles, OidcTokenIssuer(ISSUER, KEY)))


def job(resources: Optional[RuntimeResources] = None) -> JobDefinition:
    return JobDefinition(
        job_id="reverse-kyc-file", name="Reverse KYC file", project_id="kyc", job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON, target_environment_ref="prod-eks",
            execution_mode=ExecutionMode.LOCAL_POD, image="registry.example/reverse:1",
            command=["python", "-m", "reverse"], runtime_identity_ref=IDENTITY,
            resources=resources or RuntimeResources(),
        ),
        timeout_seconds=300,
    )


def scheduled(**changes) -> ScheduledJob:
    return replace(ScheduledJob(
        tenant_id="xogta", child_airflow_ref="kyc-child", environment_name="production", job=job(),
        time_trigger=TimeTrigger(time_zone="UTC", cron="*/10 * * * *"),
    ), **changes)


class Schedules:
    def __init__(self, value: ScheduledJob) -> None:
        self.value = value

    def get(self, project_id, job_id):
        return self.value


class Requests:
    """Pending manual run requests, as the Master's request store hands them."""

    def __init__(self, *requests) -> None:
        self._pending = list(requests)
        self.completed = []

    def pending(self, limit, jobs=None, known=None):
        return list(self._pending)

    def claim(self, request_id):
        return True

    def complete(self, request_id, message_id, correlation_id):
        self.completed.append(request_id)
        self._pending = [r for r in self._pending if r.request_id != request_id]

    def reject(self, request_id):
        raise AssertionError("request rejected")

    def release(self, request_id):
        raise AssertionError("request released")


class Agent:
    """The Agent side: a WorkConsumer that verifies vault workload tokens and
    a job that records what it was handed."""

    def __init__(self, bus, tmp_path, replay=None, driver_registry=None, local_resources=None, fail=False,
                 execution_store=None):
        self.environments = []

        def run_job(command, environment, timeout, extra_attributes):
            self.environments.append(dict(environment))
            if fail:
                raise RuntimeError("the Agent process died mid-run")
            return DriverResult(exit_code=0)

        codec = ContractCodec(REPOSITORY_ROOT)
        self.consumer = WorkConsumer(
            agent_id=AGENT, tenant_id="xogta", project_id="kyc", bus=bus, codec=codec,
            driver=LocalCommandDriver(run_job),
            reporter=OutcomeReporter(AGENT, bus, codec, tenant_id="xogta"),
            credential_sessions=WorkloadTokenSessionFactory(
                root=tmp_path / "tokens",
                verifier=WorkloadTokenVerifier(
                    ISSUER, [KEY.public_key()], AGENT, replay or InMemoryTokenReplayCache()),
            ),
            driver_registry=driver_registry,
            local_resources=local_resources,
            execution_store=execution_store,
        )

    def run(self, cycles: int = 5):
        for _ in range(cycles):
            outcome = self.consumer.process_once()
            if outcome is not None and outcome.envelope.message_type.value == "OUTCOME_FINAL":
                return outcome
        raise AssertionError("no final outcome")


def master(bus):
    return Dispatcher(Environments(), bus, ContractCodec(REPOSITORY_ROOT), identity_broker=broker())


def at_ten_past():
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    return now.replace(minute=(now.minute // 10) * 10)


def _assert_ran_with_token(agent: Agent, outcome, resolved: WorkDispatch):
    assert outcome.status is OutcomeStatus.SUCCESS, outcome.error
    assert outcome.schedule_instance_id == resolved.schedule_instance_id
    assert outcome.attempt_id == resolved.attempt_id
    assert outcome.attempt_number == resolved.attempt_number
    assert "ARTIO_REVEAL_TOKEN_FILE" in agent.environments[-1]


# ── the dispatch carries its run identity to the Agent ──────────────────────

def test_the_codec_carries_a_dispatch_run_identity():
    codec = ContractCodec(REPOSITORY_ROOT)
    first = scheduled().job
    work = MasterScheduler(CalendarRegistry(()), SimpleNamespace(dispatch=lambda w, preferred_agent=None: w)) \
        .dispatch_if_ready(scheduled(job=first), at_ten_past(), SchedulerState())
    retry = replace(work, envelope=replace(work.envelope, message_id=str(uuid4())), attempt_number=2,
                    attempt_id="", parent_attempt_id=work.attempt_id)
    retry = WorkDispatch(**retry.__dict__)

    for value in (work, retry):
        decoded = codec.decode_dispatch(codec.encode(value))
        assert (decoded.schedule_instance_id, decoded.attempt_id, decoded.attempt_number,
                decoded.parent_attempt_id) == (value.schedule_instance_id, value.attempt_id,
                                               value.attempt_number, value.parent_attempt_id)
        assert decoded == value


# ── every trigger kind: the token is delivered to the run ───────────────────

def test_a_cron_scheduled_run_receives_its_token(tmp_path):
    bus = InMemoryBus()
    resolved = MasterScheduler(CalendarRegistry(()), master(bus)).dispatch_if_ready(
        scheduled(), at_ten_past(), SchedulerState())
    assert resolved.trigger_context.trigger_type is TriggerType.TIME
    agent = Agent(bus, tmp_path)

    _assert_ran_with_token(agent, agent.run(), resolved)


def test_a_file_watch_run_receives_its_token(tmp_path):
    landing = tmp_path / "landing"
    landing.mkdir()
    (landing / "kyc.ready").write_text("ready")
    bus = InMemoryBus()
    resolved = MasterScheduler(CalendarRegistry(()), master(bus)).dispatch_if_ready(
        scheduled(time_trigger=None,
                  local_trigger_details={"watch_path": str(landing), "file_pattern": "*.ready"}),
        at_ten_past(), SchedulerState())
    assert resolved.trigger_context.trigger_type is TriggerType.FILE_WATCH
    agent = Agent(bus, tmp_path)

    _assert_ran_with_token(agent, agent.run(), resolved)


def test_an_event_triggered_run_receives_its_token(tmp_path):
    bus = InMemoryBus()
    resolved = MasterScheduler(CalendarRegistry(()), master(bus)).dispatch_if_ready(
        scheduled(time_trigger=None, event_triggers=(EventTrigger("kyc.files.landed"),)),
        at_ten_past(), SchedulerState(events=frozenset({"kyc.files.landed"})))
    assert resolved is not None and resolved.trigger_context.trigger_type is TriggerType.EVENT
    agent = Agent(bus, tmp_path)

    _assert_ran_with_token(agent, agent.run(), resolved)


def test_a_manual_run_receives_its_token(tmp_path):
    bus = InMemoryBus()
    request = SimpleNamespace(request_id=str(uuid4()), project_id="kyc", job_id="reverse-kyc-file",
                              requested_by="operator", parameters={"day": "2026-12-22"})
    requests = Requests(request)
    assert ManualRunProcessor(Schedules(scheduled()), requests, master(bus)).run_once(at_ten_past()) == 1
    record = bus.poll(TOPIC, "audit")
    resolved = ContractCodec(REPOSITORY_ROOT).decode_dispatch(record.value)
    agent = Agent(bus, tmp_path)

    _assert_ran_with_token(agent, agent.run(), resolved)


def test_a_retry_of_a_scheduled_run_receives_its_own_token(tmp_path):
    bus = InMemoryBus()
    dispatcher = master(bus)
    first = MasterScheduler(CalendarRegistry(()), dispatcher).dispatch_if_ready(
        scheduled(), at_ten_past(), SchedulerState())
    agent = Agent(bus, tmp_path)
    outcome = agent.run()
    _assert_ran_with_token(agent, outcome, first)

    sent = []
    recording = SimpleNamespace(dispatch=lambda work, preferred_agent=None: sent.append(dispatcher.dispatch(work)))
    kept = SimpleNamespace(get=lambda message_id: {}[message_id])  # nothing: the outcome alone is enough
    RerunDispatcher(Schedules(scheduled()), recording, kept, ContractCodec(REPOSITORY_ROOT))(
        JobAction(on=ActionEvent.FAILURE, action_type=ActionType.RERUN), outcome, str(uuid4()), str(uuid4()))
    retry = sent[0]
    assert retry.schedule_instance_id == first.schedule_instance_id and retry.attempt_number == 1

    _assert_ran_with_token(agent, agent.run(), retry)


class PreemptedOnce:
    """A resumable driver whose first attempt, on the spot pool, is preempted."""

    SUPPORTED_RUNTIMES = frozenset({RuntimeType.PYTHON})

    def __init__(self):
        self.pools = []
        self.tokens = []

    @property
    def runtime_types(self):
        return self.SUPPORTED_RUNTIMES

    def advance(self, plan):
        self.pools.append(plan.resources.pool)
        self.tokens.append(plan.environment.get("ARTIO_REVEAL_TOKEN_FILE"))
        if len(self.pools) == 1:
            return DriverResult(exit_code=143, preemption=PreemptionNotice(reason="provider-reclaim"))
        return DriverResult(exit_code=0)

    def cancel(self, message_id):
        return None


def test_a_spot_preemption_fallback_delivers_the_token_again(tmp_path):
    bus = InMemoryBus()
    spot = scheduled(job=job(RuntimeResources(
        pool="spot", capacity_class=CapacityClass.SPOT_FIRST, fallback_pool="on-demand")))
    resolved = MasterScheduler(CalendarRegistry(()), master(bus)).dispatch_if_ready(
        spot, at_ten_past(), SchedulerState())
    driver = PreemptedOnce()
    registry = DriverRegistry()
    registry.register(driver.runtime_types, driver)
    agent = Agent(bus, tmp_path, driver_registry=registry,
                  local_resources=LocalResourceManager({"spot": 1, "on-demand": 1}))

    outcome = agent.run()

    assert outcome.status is OutcomeStatus.SUCCESS, outcome.error
    assert outcome.schedule_instance_id == resolved.schedule_instance_id
    assert driver.pools == ["spot", "on-demand"]
    assert all(driver.tokens), driver.tokens


def test_a_redelivered_dispatch_receives_its_token_on_the_next_agent(tmp_path):
    """The bus hands an unacknowledged dispatch to the next Agent replica (a
    lease that ran out, a restart): it is the same run and gets its token."""
    bus = InMemoryBus()
    resolved = MasterScheduler(CalendarRegistry(()), master(bus)).dispatch_if_ready(
        scheduled(), at_ten_past(), SchedulerState())
    replay = InMemoryTokenReplayCache()
    dying = Agent(bus, tmp_path / "a", replay=replay, fail=True)
    with pytest.raises(RuntimeError, match="died"):
        dying.consumer.process_once()

    agent = Agent(bus, tmp_path / "b", replay=replay)
    _assert_ran_with_token(agent, agent.run(), resolved)


# ── a refused token fails that run; the Agent keeps serving ─────────────────

def _mismatched(bus):
    """A dispatch whose token was minted for another run."""
    dispatcher = master(bus)
    work = MasterScheduler(CalendarRegistry(()), SimpleNamespace(dispatch=lambda w, preferred_agent=None: w)) \
        .dispatch_if_ready(scheduled(), at_ten_past(), SchedulerState())
    handle = broker().mint(IdentityRequest(
        identity_ref=IDENTITY, target_environment_id="prod-eks", project_id="kyc", agent_id=AGENT,
        job_id=work.job_id, run_id=str(uuid4()), attempt_id=work.attempt_id,
    ), lambda request: True).credential_handle
    forged = replace(work, envelope=replace(work.envelope, target=AGENT),
                     launch_spec=replace(work.launch_spec, runtime_identity_ref=handle))
    bus.publish(TOPIC, "kyc", ContractCodec(REPOSITORY_ROOT).encode(forged))
    return dispatcher, forged


def test_a_refused_token_fails_only_that_run_and_the_agent_keeps_serving(tmp_path, caplog):
    bus = InMemoryBus()
    dispatcher, refused = _mismatched(bus)
    agent = Agent(bus, tmp_path)

    with caplog.at_level(logging.INFO):
        outcome = agent.consumer.process_once()

    assert outcome is not None, "the refused run reported nothing"
    assert outcome.status is OutcomeStatus.FAILED
    assert outcome.envelope.correlation_id == refused.envelope.message_id
    assert outcome.schedule_instance_id == refused.schedule_instance_id
    assert "identity token was minted for another run" in outcome.error
    assert agent.environments == [], "the job ran without its token"
    assert "vault workload token refused" in caplog.text
    assert not (tmp_path / "tokens").exists() or not any((tmp_path / "tokens").iterdir())

    # Acknowledged, and the Agent serves the next dispatch.
    later = at_ten_past() + timedelta(minutes=10)
    resolved = MasterScheduler(CalendarRegistry(()), dispatcher).dispatch_if_ready(
        scheduled(), later, SchedulerState())
    _assert_ran_with_token(agent, agent.run(), resolved)


def test_a_refused_run_is_journalled_as_completed(tmp_path, postgres_dsn):
    bus = InMemoryBus()
    _, refused = _mismatched(bus)
    store = PostgresExecutionStore(postgres_dsn)
    try:
        agent = Agent(bus, tmp_path, execution_store=store)
        outcome = agent.consumer.process_once()

        assert outcome.status is OutcomeStatus.FAILED
        journalled = store.get(refused.envelope.message_id)
        assert journalled.status == "COMPLETED"
        assert journalled.run_id == outcome.run_id
        # Redelivered, it is not run (or refused) again.
        assert agent.consumer.process_once() is None
    finally:
        store.close()


class RefusesSecondDelivery(InMemoryTokenReplayCache):
    """A replay cache that refuses the token the second time, as one whose
    record was lost would: the fallback cannot be given the run's identity."""

    def __init__(self):
        super().__init__()
        self.claims = 0

    def claim(self, jti, message_id, expires_at, now=None):
        self.claims += 1
        if self.claims > 1:
            raise ValueError("identity token was already delivered to another dispatch")
        return super().claim(jti, message_id, expires_at, now=now)


def test_a_refused_identity_on_the_spot_fallback_fails_only_that_run(tmp_path):
    bus = InMemoryBus()
    spot = scheduled(job=job(RuntimeResources(
        pool="spot", capacity_class=CapacityClass.SPOT_FIRST, fallback_pool="on-demand")))
    dispatcher = master(bus)
    resolved = MasterScheduler(CalendarRegistry(()), dispatcher).dispatch_if_ready(
        spot, at_ten_past(), SchedulerState())
    driver = PreemptedOnce()
    registry = DriverRegistry()
    registry.register(driver.runtime_types, driver)
    agent = Agent(bus, tmp_path, replay=RefusesSecondDelivery(), driver_registry=registry,
                  local_resources=LocalResourceManager({"spot": 1, "on-demand": 1}))

    outcome = agent.run()

    assert outcome.status is OutcomeStatus.FAILED
    assert outcome.schedule_instance_id == resolved.schedule_instance_id
    assert "already delivered" in outcome.error
    assert driver.pools == ["spot"]
    assert agent.consumer.process_once() is None  # acknowledged; nothing left
