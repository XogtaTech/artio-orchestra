"""A run whose identity is refused when an attempt at it was already made may have
committed rows, and must not say that it can be sent again.

An Agent that takes a dispatch afresh, or goes on after the machine under a job was
taken away, asks for the run's identity once more. A refusal there ends the run
before a driver has it, but not before a driver ever had it.
"""

import json
from dataclasses import replace

from artio_orchestra_agent import DriverRegistry, LocalResourceManager, OutcomeReporter, PostgresExecutionStore, WorkConsumer
from artio_orchestra_agent.drivers import LocalCommandDriver
from artio_orchestra_agent.run_state import RUN_STATE_KEY
from artio_orchestra_core import CapacityClass, ContractCodec, OutcomeStatus, RuntimeResources
from artio_orchestra_kafka import InMemoryBus, TopicNames
from test_resumable_delivery import ROOT, PreemptingCheckpointDriver, work_request

GOVERNANCE = json.dumps({"artio_orchestra_governance": {
    "dataset_id": "finance.daily-ledger", "identity_audit_handle": "irsa:finance-runner",
    "component_version": "2.4.0", "definition_version": "7",
}}).encode()


class Identities:
    """Gives the run its identity a number of times, and refuses it afterwards."""

    def __init__(self, good_for: int) -> None:
        self._left = good_for

    def open(self, plan):
        if self._left == 0:
            raise ValueError("the token was already delivered")
        self._left -= 1
        return None


def governed(spot: bool = False):
    request = work_request()
    resources = RuntimeResources(
        pool="spot", capacity_class=CapacityClass.SPOT_FIRST, fallback_pool="on-demand", checkpoint_enabled=True,
    ) if spot else RuntimeResources()
    return replace(
        request, envelope=replace(request.envelope, extra_attributes=GOVERNANCE),
        launch_spec=replace(request.launch_spec, resources=resources),
    )


def consumer(bus, driver, identities, store=None) -> WorkConsumer:
    codec = ContractCodec(ROOT)
    registry = DriverRegistry()
    registry.register(driver.runtime_types, driver)
    return WorkConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec, LocalCommandDriver(),
        OutcomeReporter("finance-agent-a", bus, codec, tenant_id="xogta"),
        driver_registry=registry, execution_store=store, credential_sessions=identities,
        local_resources=LocalResourceManager({"spot": 1, "on-demand": 1}),
    )


def may_be_sent_again(outcome) -> bool:
    assert outcome.status is OutcomeStatus.FAILED
    return not json.loads(outcome.envelope.extra_attributes)[RUN_STATE_KEY]["rows_must_not_be_resent"]


def publish(bus, request) -> None:
    bus.publish(TopicNames.work("xogta", "finance"), "finance", ContractCodec(ROOT).encode(request))


def test_refused_before_anything_ran_may_be_sent_again() -> None:
    bus = InMemoryBus()
    publish(bus, governed())

    assert may_be_sent_again(consumer(bus, PreemptingCheckpointDriver(), Identities(0)).process_once())


def test_refused_after_the_machine_was_taken_away_must_not_be_sent_again() -> None:
    bus = InMemoryBus()
    publish(bus, governed(spot=True))
    driver = PreemptingCheckpointDriver()
    agent = consumer(bus, driver, Identities(1))

    assert agent.process_once() is None
    assert driver.advanced_pools == ["spot"]  # it ran

    assert not may_be_sent_again(agent.process_once())


def test_refused_in_the_next_agent_process_must_not_be_sent_again(postgres_dsn) -> None:
    bus = InMemoryBus()
    request = governed()
    publish(bus, request)
    store = PostgresExecutionStore(postgres_dsn)
    store.start(  # by an Agent process that ended before it could say how the run went
        request.envelope.message_id, "run-1", request.launch_spec.runtime_type, request.envelope.timestamp,
    )

    assert not may_be_sent_again(consumer(bus, PreemptingCheckpointDriver(), Identities(0), store).process_once())
