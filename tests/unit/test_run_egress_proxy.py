"""A run records the egress proxy its Agent ran it with.

The Agent honours the site's HTTPS_PROXY (refusing a malformed value at
startup), warns once that the address the proxy connects to cannot be
checked, and puts the proxy (redacted host:port) on every final outcome; the
Master keeps it on the run record and shows it in the API.
"""

import base64
import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path
from uuid import uuid4

import pytest

from artio_orchestra_agent import DriverResult, OutcomeReporter
from artio_orchestra_agent.app import AgentSettings
from artio_orchestra_core import ContractCodec, Envelope, MessageType, Outcome, OutcomeStatus
from artio_orchestra_identity import own_link
from artio_orchestra_kafka import InMemoryBus
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from tests.egress_proxy_support import PROXY_SECRET, PROXY_USER
from tests.unit.test_agent_app import environment as agent_environment
from tests.unit.test_clock_step_back import STARTED, dispatch

ROOT = Path(__file__).parents[2]
ENDED = STARTED + timedelta(seconds=5)
DISPATCH = str(uuid4())


def _reporter(bus, proxy=None):
    return OutcomeReporter("finance-agent-a", bus, ContractCodec(ROOT), tenant_id="xogta", egress_proxy=proxy)


def _attributes(outcome):
    return json.loads(outcome.envelope.extra_attributes)


def test_a_final_outcome_records_the_agents_egress_proxy() -> None:
    outcome = _reporter(InMemoryBus(), "proxy.example.test:3128").final(
        dispatch(), "run-1", STARTED, ENDED, DriverResult(exit_code=0))
    assert _attributes(outcome)[own_link.EGRESS_PROXY_ATTRIBUTE] == "proxy.example.test:3128"


def test_the_producers_own_attributes_are_kept_beside_the_proxy() -> None:
    producer = b"\x00not json"
    outcome = _reporter(InMemoryBus(), "proxy.example.test:3128").final(
        dispatch(), "run-1", STARTED, ENDED, DriverResult(exit_code=0, extra_attributes=producer))
    document = _attributes(outcome)
    assert base64.b64decode(document["producer_extra_attributes_base64"]) == producer
    assert document[own_link.EGRESS_PROXY_ATTRIBUTE] == "proxy.example.test:3128"
    merged = own_link.with_egress_proxy_attribute(b'{"date":"2026-12-21"}', "proxy.example.test:3128")
    assert json.loads(merged) == {"date": "2026-12-21", own_link.EGRESS_PROXY_ATTRIBUTE: "proxy.example.test:3128"}


def test_a_direct_agent_records_nothing() -> None:
    outcome = _reporter(InMemoryBus()).final(dispatch(), "run-1", STARTED, ENDED, DriverResult(exit_code=0))
    assert outcome.envelope.extra_attributes == b""


def test_the_agent_refuses_a_malformed_proxy_and_redacts_a_good_one(caplog, monkeypatch) -> None:
    bad = agent_environment()
    bad["HTTPS_PROXY"] = "socks5://{}:{}@proxy.example.test:1080".format(PROXY_USER, PROXY_SECRET)
    with pytest.raises(ValueError, match="HTTPS_PROXY") as raised:
        AgentSettings.from_environment(bad)
    assert PROXY_SECRET not in str(raised.value)

    good = agent_environment()
    good["https_proxy"] = "http://{}:{}@proxy.example.test:3128".format(PROXY_USER, PROXY_SECRET)
    settings = AgentSettings.from_environment(good)
    assert settings.egress_proxy.redacted == "http://REDACTED@proxy.example.test:3128"
    assert PROXY_SECRET not in repr(settings)
    assert AgentSettings.from_environment(agent_environment()).egress_proxy is None

    monkeypatch.setattr(own_link, "_WARNED", set())
    with caplog.at_level(logging.WARNING, logger=own_link.LOGGER.name):
        for _ in range(3):
            own_link.warn_egress_proxy(settings.egress_proxy, "the Agent")
    warnings = [record.getMessage() for record in caplog.records if record.levelno == logging.WARNING]
    assert len(warnings) == 1
    assert "proxy.example.test:3128" in warnings[0]
    assert PROXY_SECRET not in caplog.text and PROXY_USER not in caplog.text


def _outcome(run_id, status, at, attributes=b""):
    message_type = MessageType.OUTCOME_PROGRESS if status is OutcomeStatus.RUNNING else MessageType.OUTCOME_FINAL
    return Outcome(
        envelope=Envelope(message_id=str(uuid4()), correlation_id=DISPATCH, message_type=message_type,
                          timestamp=at, source="finance-agent-a", target="master.outcome-consumer",
                          project_id="finance", tenant_id="xogta", extra_attributes=attributes),
        job_id="ledger", run_id=run_id, status=status, started_at=at,
        ended_at=None if status is OutcomeStatus.RUNNING else at,
    )


def test_the_run_record_keeps_the_proxy(postgres_dsn) -> None:
    store = PostgresSchedulerStateStore(postgres_dsn)
    at = datetime(2026, 12, 21, 9, 0, tzinfo=timezone.utc)
    proxied = own_link.with_egress_proxy_attribute(b"", "proxy.example.test:3128")
    store.record_outcome(_outcome("run-1", OutcomeStatus.SUCCESS, at, proxied))
    assert store.get_run("finance", "run-1").proxy == "proxy.example.test:3128"
    store.record_outcome(_outcome("run-2", OutcomeStatus.SUCCESS, at))
    assert store.get_run("finance", "run-2").proxy is None
    # A progress report carries no record of the proxy and does not erase one.
    store.record_outcome(_outcome("run-3", OutcomeStatus.SUCCESS, at, proxied))
    store.record_outcome(_outcome("run-3", OutcomeStatus.RUNNING, at + timedelta(seconds=1)))
    assert store.get_run("finance", "run-3").proxy == "proxy.example.test:3128"
    store.close()
