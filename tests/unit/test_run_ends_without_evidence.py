"""A governed run whose evidence Orchestra cannot take still ends.

The refusal stands: nothing is signed or imported, and the run is never a
success. But the job is over, and a run left RUNNING blocks its job until
somebody steps in. Two ways here: the job left no evidence the Agent can sign,
or the Master refused what arrived.
"""

import json
import sys
import time
from dataclasses import replace
from types import SimpleNamespace

import pytest

from artio_orchestra_agent import DriverResult
from artio_orchestra_agent.drivers import InterruptibleLocalCommandDriver
from artio_orchestra_agent.governance import EVIDENCE_KEY, GovernanceHandoffManager
from artio_orchestra_agent.run_state import RUN_STATE_KEY
from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    Dataset,
    JobAction,
    OutcomeStatus,
)
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_kafka.retry import ConsumerRetrySettings
from artio_orchestra_master.actions import (
    NotificationEnqueuer,
    PostRunActionExecutor,
    PostgresActionExecutionStore,
)
from artio_orchestra_master.dataset_registry import PostgresDatasetRegistry
from artio_orchestra_master.governance import GovernanceBundleImporter
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.outcomes import OutcomeConsumer
from artio_orchestra_master.recovery_policy import RecoveryPolicy
from tests.unit.test_committed_pending import (
    AT,
    CODEC,
    NATIVE_RUN_ID,
    SIGNER,
    VERIFIER,
    Master,
    committed_outcome,
    final,
    governed_plan,
    signed_bundle,
    spool,
    work_dispatch,
    write_run_state,
)

NO_BUNDLE = "governed execution did not produce its evidence bundle"


def governed(tmp_path, bundle=None, **result):
    """The outcome the Agent reports for a governed job that ended so."""
    _, handoff = GovernanceHandoffManager(spool(tmp_path)).prepare_local(governed_plan())
    if bundle is not None:
        handoff.evidence_path.write_text(bundle)
    bus = InMemoryBus()
    outcome = final(DriverResult(governance_handoff=handoff, **result), bus=bus)
    assert bus.poll(TopicNames.outcomes("xogta"), "test") is not None
    assert not handoff.context_path.parent.exists()
    payload = json.loads(outcome.envelope.extra_attributes)
    assert EVIDENCE_KEY not in payload
    return outcome.status, payload[RUN_STATE_KEY]


def started(run_dir) -> dict:
    return {"stdout": "artio-run: run {} started — {}\n".format(NATIVE_RUN_ID, run_dir)}


# ── the Agent: how a governed job without usable evidence ends ─────────────


def test_a_job_that_finished_without_its_bundle_is_committed_pending(tmp_path) -> None:
    status, state = governed(tmp_path, exit_code=0)

    assert status is OutcomeStatus.COMMITTED_PENDING
    assert state["evidence_error"] == NO_BUNDLE
    assert state["pending"] == ["evidence"]
    assert state["rows_must_not_be_resent"] is True


@pytest.mark.parametrize(("bundle", "reason"), (
    ("{", "not valid JSON"),
    (json.dumps({"schema_version": "0.1"}), "unsupported"),
))
def test_a_bundle_the_agent_cannot_sign_does_not_make_a_success(tmp_path, bundle, reason) -> None:
    status, state = governed(tmp_path, bundle=bundle, exit_code=0)

    assert status is OutcomeStatus.COMMITTED_PENDING
    assert reason in state["evidence_error"]


def test_a_job_that_failed_before_a_run_began_has_failed_and_may_run_again(tmp_path) -> None:
    status, state = governed(tmp_path, exit_code=1, error="contract cards.yaml: no such catalog")

    assert status is OutcomeStatus.FAILED
    assert state["evidence_error"] == NO_BUNDLE
    assert state["rows_must_not_be_resent"] is False


def test_a_run_whose_state_says_nothing_committed_may_run_again(tmp_path) -> None:
    run_dir = tmp_path / "runs" / "r1"
    write_run_state(run_dir, data="not_committed", rows_must_not_be_resent=False)

    status, state = governed(tmp_path, exit_code=-9, outputs=started(run_dir))

    assert (status, state["rows_must_not_be_resent"]) == (OutcomeStatus.FAILED, False)


def test_a_run_killed_after_it_committed_is_committed_pending(tmp_path) -> None:
    run_dir = tmp_path / "runs" / "r1"
    write_run_state(run_dir, evidence="pending")

    status, state = governed(tmp_path, exit_code=-9, outputs=started(run_dir))

    assert status is OutcomeStatus.COMMITTED_PENDING
    assert state["native_run_id"] == NATIVE_RUN_ID
    assert state["pending"] == ["evidence"]


@pytest.mark.parametrize("ended", (
    {"exit_code": -9},
    {"exit_code": 137},
    {"exit_code": 1, "interrupted": True},
))
def test_a_run_that_was_killed_may_have_committed(tmp_path, ended) -> None:
    status, state = governed(tmp_path, outputs=started(tmp_path / "gone"), **ended)

    assert status is OutcomeStatus.FAILED
    assert state["rows_must_not_be_resent"] is True


def test_a_governed_job_stopped_by_its_timeout_keeps_what_it_said(tmp_path) -> None:
    plan = replace(
        governed_plan(),
        command=(sys.executable, "-c", "import time; print('artio-run: run r started \\u2014 /x', flush=True); time.sleep(60)"),
        timeout_seconds=1,
    )
    driver = InterruptibleLocalCommandDriver(governance=GovernanceHandoffManager(spool(tmp_path)))
    result = None
    until = time.monotonic() + 30
    while result is None and time.monotonic() < until:
        result = driver.advance(plan)
        time.sleep(0.05)

    outcome = final(result)

    assert outcome.status is OutcomeStatus.FAILED
    assert outcome.error == "local execution timed out"
    assert json.loads(outcome.envelope.extra_attributes)[RUN_STATE_KEY]["rows_must_not_be_resent"] is True
    assert driver.advance(plan).error == "local execution cancelled"


def executed(dsn: str, value) -> tuple:
    calls = []
    notifications = PostgresNotificationOutbox(dsn)
    policy = RecoveryPolicy(restart=True, compensating_job_id="reverse", escalation_channels=("pager",))
    PostRunActionExecutor(
        SimpleNamespace(get=lambda project, job: SimpleNamespace(
            actions=(JobAction(ActionEvent.FAILURE, ActionType.RERUN),),
            job=SimpleNamespace(recovery_policy=policy),
        )),
        PostgresActionExecutionStore(dsn),
        None,
        rerun_dispatcher=lambda *args: calls.append("rerun"),
        downstream_enqueuer=lambda *args: calls.append("compensate"),
        notification_enqueuer=NotificationEnqueuer(notifications),
    ).execute(value)
    return calls, [item.message for item in notifications.list_for_project("finance", 10)]


def failed_with_state(may_have_committed: bool):
    value = committed_outcome(status=OutcomeStatus.FAILED, exit_code=-9, error=None)
    state = {"rows_must_not_be_resent": may_have_committed, "evidence_error": NO_BUNDLE, "bundle_received": False}
    return replace(value, envelope=replace(
        value.envelope, extra_attributes=json.dumps({RUN_STATE_KEY: state}).encode()))


def test_a_failed_run_that_may_have_committed_is_alerted_on_and_not_retried(postgres_dsn) -> None:
    calls, [message] = executed(postgres_dsn, failed_with_state(True))

    assert calls == []
    assert NO_BUNDLE in message and "may have committed rows" in message


def test_a_failed_run_that_committed_nothing_is_retried_as_configured(postgres_dsn) -> None:
    calls, _ = executed(postgres_dsn, failed_with_state(False))

    assert "rerun" in calls


# ── the Master: evidence that arrived and is refused ───────────────────────


def arrival(status=OutcomeStatus.SUCCESS, exit_code=0):
    """A finished run's outcome, its bundle signed by the Agent, for a dataset
    nobody has registered."""
    correlation_id = work_dispatch().envelope.message_id
    bundle = signed_bundle(correlation_id, dataset_id="finance.new-table", dataset_versions=[{
        "dataset_version_id": "v1", "tenant_id": "xogta", "producer_run_id": NATIVE_RUN_ID,
        "schema_fingerprint": "sha256:1", "definition_version": "1", "created_at": AT.isoformat(),
    }])
    value = committed_outcome(status=status, exit_code=exit_code, error=None, downstream_signals=["ledger.ready"])
    return replace(value, envelope=replace(
        value.envelope, correlation_id=correlation_id, extra_attributes=json.dumps({EVIDENCE_KEY: {
            "schema_version": "1.0.0", "bundle": bundle, "attestation": SIGNER.sign(bundle),
        }}).encode()))


def register_new_table(dsn: str) -> None:
    PostgresDatasetRegistry(dsn).register(Dataset(
        dataset_id="finance.new-table", tenant_id="xogta", project_id="finance",
        name="New table", owner_id="owner", steward_id="steward", created_at=AT, updated_at=AT,
    ))


def test_refused_evidence_ends_the_run_and_a_replay_completes_it(postgres_dsn) -> None:
    master = Master(postgres_dsn)
    outcome = arrival()
    running = replace(outcome, status=OutcomeStatus.RUNNING, ended_at=None, exit_code=None, downstream_signals=[], envelope=replace(
        outcome.envelope, message_id="11111111-1111-4111-8111-111111111111",
        message_type=type(outcome.envelope.message_type).OUTCOME_PROGRESS, extra_attributes=b""))
    master.receive(running)

    master.receive(outcome)

    run = master.run()
    assert run["status"] == "COMMITTED_PENDING"
    assert run["evidence"]["evidence"] == "REJECTED"
    assert "finance.new-table" in run["evidence"]["run_state"]["evidence_error"]
    assert run["evidence"]["signature"] == "NOT_RECORDED"
    snapshot = master.states.current_state()
    assert snapshot.outcomes[("finance", "daily-ledger")] is OutcomeStatus.COMMITTED_PENDING
    assert not snapshot.project_signals
    [dead] = master.dead_letters()

    # Replayed with nothing fixed: refused again, for the same reason.
    master.bus.publish(dead.source_topic, dead.source_key, dead.payload)
    master.consumer.process_once()
    assert master.run()["evidence"]["evidence"] == "REJECTED"
    [dead] = master.dead_letters()

    register_new_table(postgres_dsn)
    master.bus.publish(dead.source_topic, dead.source_key, dead.payload)
    master.consumer.process_once()

    run = master.run()
    assert run["status"] == "SUCCESS"
    assert run["evidence"]["evidence"] == "DELIVERED"
    assert run["evidence"]["signature"] == "RECORDED"
    assert run["evidence"]["pending"] == []
    assert master.states.current_state().project_signals
    assert master.dead_letters() == []


def test_a_failed_run_with_refused_evidence_has_failed(postgres_dsn) -> None:
    master = Master(postgres_dsn)
    master.receive(arrival(status=OutcomeStatus.FAILED, exit_code=1))

    run = master.run()
    assert run["status"] == "FAILED"
    assert run["evidence"]["evidence"] == "REJECTED"
    [dead] = master.dead_letters()

    register_new_table(postgres_dsn)
    master.bus.publish(dead.source_topic, dead.source_key, dead.payload)
    master.consumer.process_once()
    run = master.run()
    assert (run["status"], run["evidence"]["evidence"]) == ("FAILED", "DELIVERED")


def test_refused_evidence_does_not_change_a_run_that_has_ended(postgres_dsn) -> None:
    master = Master(postgres_dsn)
    good = arrival()
    register_new_table(postgres_dsn)
    master.receive(good)
    assert master.run()["status"] == "SUCCESS"
    document = json.loads(good.envelope.extra_attributes)
    document[EVIDENCE_KEY]["attestation"]["signature"] = "AAAA"

    master.receive(replace(good, envelope=replace(
        good.envelope, message_id="22222222-2222-4222-8222-222222222222",
        extra_attributes=json.dumps(document).encode())))

    assert master.run()["status"] == "SUCCESS"
    assert len(master.dead_letters()) == 1


def test_an_outcome_whose_evidence_cannot_be_fetched_ends_its_run(postgres_dsn) -> None:
    """Every attempt failed on the way, not on the evidence."""
    master = Master(postgres_dsn)

    class Unreachable:
        def read_json(self, uri):
            raise ConnectionError("the evidence store does not answer")

    from artio_orchestra_kafka import ConsumerRetryCoordinator
    from artio_orchestra_kafka.postgres_retry import PostgresConsumerRetryStore
    master.consumer = OutcomeConsumer(
        "xogta", master.bus, CODEC, state_sink=master.states,
        governance_importer=GovernanceBundleImporter(
            PostgresDatasetRegistry(postgres_dsn), master.evidence, uri_resolver=Unreachable(), verifier=VERIFIER),
        retry_coordinator=ConsumerRetryCoordinator(
            PostgresConsumerRetryStore(postgres_dsn), ConsumerRetrySettings(max_attempts=1)),
    )
    outcome = arrival()
    document = {EVIDENCE_KEY: {"schema_version": "1.0.0", "transport": "URI", "evidence_uri": "s3://e/1.json"}}

    master.receive(replace(outcome, envelope=replace(
        outcome.envelope, extra_attributes=json.dumps(document).encode())))

    run = master.run()
    assert run["status"] == "COMMITTED_PENDING"
    assert "does not answer" in run["evidence"]["run_state"]["evidence_error"]
    assert len(master.dead_letters()) == 1
