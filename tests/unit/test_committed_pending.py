"""artio-run's run states, as Orchestra sees them.

artio-run exits 3 when a run's rows committed and its checkpoint, evidence or
archive is still pending. Orchestra records that as COMMITTED_PENDING: never
retried, never compensated, its dependants held, and its evidence accepted
later — signed by the Agent that ran it, and only for that run.
"""

import json
import os
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
from fastapi.testclient import TestClient
from fastavro import schemaless_reader

from artio_orchestra_agent import DriverResult, OutcomeReporter
from artio_orchestra_agent import evidence as evidence_cli
from artio_orchestra_agent.governance import (
    EVIDENCE_KEY,
    GovernanceEvidenceCollector,
    GovernanceHandoffManager,
)
from artio_orchestra_agent.run_state import RUN_STATE_KEY
from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    ContractCodec,
    Dataset,
    DependencyCondition,
    Ed25519BundleSigner,
    Ed25519BundleVerifier,
    Envelope,
    ExecutionMode,
    JobAction,
    JobDependency,
    LaunchSpec,
    MessageType,
    Outcome,
    OutcomeStatus,
    RuntimeType,
)
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_master.actions import (
    NotificationEnqueuer,
    PostRunActionExecutor,
    PostgresActionExecutionStore,
)
from artio_orchestra_master.api import create_api
from artio_orchestra_master.dataset_registry import PostgresDatasetRegistry
from artio_orchestra_master.dispatch_outbox import PostgresDispatchOutbox
from artio_orchestra_master.evidence_store import PostgresEvidenceStore
from artio_orchestra_master.governance import GovernanceBundleImporter
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.outcomes import OutcomeConsumer
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.project_registry import PostgresProjectRegistry
from artio_orchestra_master.recovery_policy import RecoveryPolicy
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.run_trends import PostgresRunTrendStore
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_master.scheduler import MasterScheduler, ScheduledJob, SchedulerState
from artio_orchestra_master.state_store import PostgresSchedulerStateStore

from tests.unit.test_governance_handoff import governed_plan
from tests.unit.test_master_api import headers
from tests.unit.test_registry_and_driver import work_dispatch


ROOT = Path(__file__).parents[2]
CODEC = ContractCodec(ROOT)
AT = datetime(2026, 12, 20, 9, 30, tzinfo=timezone.utc)
SIGNING_KEY = Ed25519PrivateKey.generate()
SIGNER = Ed25519BundleSigner("finance-agent", SIGNING_KEY)
VERIFIER = Ed25519BundleVerifier({"finance-agent": SIGNING_KEY.public_key()})
NATIVE_RUN_ID = "0a1b2c3d-run"

# What artio-run prints on stderr when it exits 3 (cmd/artio-run, reportCommitted).
def artio_run_report(state_path: Path, run_id: str = NATIVE_RUN_ID) -> str:
    return (
        "level=INFO msg=\"ingest committed\"\n"
        "run committed: {} — the rows are in the destination. DO NOT RESEND THEM.\n"
        "  data: committed, checkpoint: published, evidence: failed\n"
        "  evidence: open /evidence/bundle.json: no such file or directory\n"
        "  deliver the evidence alone: artio-run evidence retry {} -contract c.yaml\n"
        "  state: {}\n"
    ).format(run_id, state_path.parent, state_path)


def write_run_state(directory: Path, **overrides) -> Path:
    state = {
        "run_id": NATIVE_RUN_ID,
        "contract": "daily-ledger",
        "run_dir": str(directory),
        "data": "committed",
        "checkpoint": "published",
        "evidence": "failed",
        "evidence_error": "open /evidence/bundle.json: no such file or directory",
        "evidence_attempts": 1,
        "rows_must_not_be_resent": True,
        "guidance": "The rows of this run are in the destination. Do not run this window again "
                    "or resend its rows. Evidence was not delivered.",
        "updated_at": "2026-12-20T09:30:00Z",
    }
    state.update(overrides)
    directory.mkdir(parents=True, exist_ok=True)
    path = directory / "run-state.json"
    path.write_text(json.dumps(state))
    return path


def spool(tmp_path: Path) -> Path:
    directory = tmp_path / "spool"
    directory.mkdir(exist_ok=True)
    return directory


def reporter(bus=None) -> OutcomeReporter:
    return OutcomeReporter(
        "finance-agent",
        bus or InMemoryBus(),
        CODEC,
        governance=GovernanceEvidenceCollector(signer=SIGNER),
        tenant_id="xogta",
    )


def final(result: DriverResult, work=None, bus=None) -> Outcome:
    work = work or work_dispatch()
    return reporter(bus).final(work, "agent-run-1", work.envelope.timestamp, work.envelope.timestamp, result)


# ── the Agent: exit 3 ───────────────────────────────────────────────────────


def test_exit_3_with_missing_bundle_is_committed_pending_with_evidence_pending(tmp_path) -> None:
    _, handoff = GovernanceHandoffManager(spool(tmp_path)).prepare_local(governed_plan())
    state_path = write_run_state(tmp_path / "runs" / "r1")

    outcome = final(DriverResult(
        exit_code=3, error=artio_run_report(state_path), governance_handoff=handoff,
    ))

    assert outcome.status is OutcomeStatus.COMMITTED_PENDING
    payload = json.loads(outcome.envelope.extra_attributes)
    # No bundle, and no error about it: the evidence is pending.
    assert EVIDENCE_KEY not in payload
    state = payload[RUN_STATE_KEY]
    assert state["native_run_id"] == NATIVE_RUN_ID
    assert state["data"] == "committed"
    assert state["rows_must_not_be_resent"] is True
    assert state["evidence"] == "failed"
    assert state["pending"] == ["evidence"]
    assert state["bundle_received"] is False
    assert "Do not run this window again" in state["guidance"]
    assert not handoff.context_path.parent.exists()


def test_exit_3_without_a_readable_run_state_is_still_committed_pending(tmp_path) -> None:
    _, handoff = GovernanceHandoffManager(tmp_path).prepare_local(governed_plan())

    outcome = final(DriverResult(exit_code=3, error="", governance_handoff=handoff))

    assert outcome.status is OutcomeStatus.COMMITTED_PENDING
    state = json.loads(outcome.envelope.extra_attributes)[RUN_STATE_KEY]
    assert state["pending"] == ["evidence"]
    assert "state_unavailable" in state


def test_a_failed_governed_run_without_its_bundle_has_failed_and_nothing_is_signed(tmp_path) -> None:
    _, handoff = GovernanceHandoffManager(tmp_path).prepare_local(governed_plan())

    outcome = final(DriverResult(exit_code=1, governance_handoff=handoff))

    assert outcome.status is OutcomeStatus.FAILED
    payload = json.loads(outcome.envelope.extra_attributes)
    assert EVIDENCE_KEY not in payload
    assert "did not produce its evidence bundle" in payload[RUN_STATE_KEY]["evidence_error"]


def test_exit_3_with_the_bundle_written_carries_both(tmp_path) -> None:
    _, handoff = GovernanceHandoffManager(spool(tmp_path)).prepare_local(governed_plan())
    bundle = signed_bundle(work_dispatch().envelope.message_id)
    handoff.evidence_path.write_text(json.dumps(bundle))
    state_path = write_run_state(
        tmp_path / "runs" / "r1", evidence="delivered", checkpoint="pending",
        checkpoint_error="state directory is read-only",
    )

    outcome = final(DriverResult(exit_code=3, error=artio_run_report(state_path), governance_handoff=handoff))

    assert outcome.status is OutcomeStatus.COMMITTED_PENDING
    payload = json.loads(outcome.envelope.extra_attributes)
    assert payload[EVIDENCE_KEY]["bundle"] == bundle
    assert payload[RUN_STATE_KEY]["pending"] == ["checkpoint"]


def test_an_ungoverned_artio_run_job_that_exits_3_is_committed_pending(tmp_path) -> None:
    state_path = write_run_state(tmp_path / "runs" / "r1")

    outcome = final(DriverResult(exit_code=3, error=artio_run_report(state_path)))

    assert outcome.status is OutcomeStatus.COMMITTED_PENDING
    assert json.loads(outcome.envelope.extra_attributes)[RUN_STATE_KEY]["pending"] == ["evidence"]


def test_any_other_job_that_exits_3_has_failed() -> None:
    outcome = final(DriverResult(exit_code=3, error="raw.customer_profile has no append snapshot yet\n"))

    assert outcome.status is OutcomeStatus.FAILED
    assert outcome.envelope.extra_attributes == b""


# ── the run state belongs to this run ──────────────────────────────────────


def _state_now(result: DriverResult, started_at=None) -> dict:
    work = work_dispatch()
    started_at = started_at or datetime.now(timezone.utc)
    outcome = reporter().final(work, "agent-run-1", started_at, started_at, result)
    assert outcome.status is OutcomeStatus.COMMITTED_PENDING
    return json.loads(outcome.envelope.extra_attributes)[RUN_STATE_KEY]


def _ignored(state: dict, reason: str) -> None:
    assert reason in state["state_unavailable"]
    # Nothing from the file is reported as this run's.
    for name in ("guidance", "evidence", "data", "checkpoint", "contract", "state_path"):
        assert name not in state
    assert state["pending"] == []
    assert state["rows_must_not_be_resent"] is True


def test_a_state_file_left_by_an_earlier_run_is_ignored(tmp_path) -> None:
    state_path = write_run_state(tmp_path / "runs" / "r1")
    an_hour_ago = datetime.now(timezone.utc).timestamp() - 3600
    os.utime(state_path, (an_hour_ago, an_hour_ago))

    state = _state_now(DriverResult(exit_code=3, error=artio_run_report(state_path)))

    _ignored(state, "before this execution started")
    assert state["native_run_id"] == NATIVE_RUN_ID


def test_another_runs_state_file_is_ignored(tmp_path) -> None:
    # The report names this run; the file it points at is another run's.
    state_path = write_run_state(tmp_path / "runs" / "other", run_id="9f8e7d-other-run")

    state = _state_now(DriverResult(exit_code=3, error=artio_run_report(state_path)))

    _ignored(state, "'9f8e7d-other-run', not this run's '{}'".format(NATIVE_RUN_ID))
    assert state["native_run_id"] == NATIVE_RUN_ID


def test_a_state_file_outside_its_runs_directory_is_ignored(tmp_path) -> None:
    # Copied (or pointed) somewhere other than the run directory it records.
    state_path = write_run_state(tmp_path / "elsewhere", run_dir=str(tmp_path / "runs" / "r1"))

    _ignored(_state_now(DriverResult(exit_code=3, error=artio_run_report(state_path))),
             "not in its run's own directory")


def test_a_state_file_reached_through_a_symlink_is_ignored(tmp_path) -> None:
    real = write_run_state(tmp_path / "runs" / "r1")
    linked = tmp_path / "runs" / "r2"
    linked.mkdir()
    (linked / "run-state.json").symlink_to(real)

    _ignored(_state_now(DriverResult(exit_code=3, error=artio_run_report(linked / "run-state.json"))),
             "symbolic link")


def test_a_governed_runs_state_must_name_the_run_its_bundle_is_for(tmp_path) -> None:
    _, handoff = GovernanceHandoffManager(spool(tmp_path)).prepare_local(governed_plan())
    handoff.evidence_path.write_text(json.dumps(
        signed_bundle(work_dispatch().envelope.message_id, native_run_id="this-dispatch-run")))
    # The job's report and its state agree with each other, but not with the
    # run this dispatch's evidence describes.
    state_path = write_run_state(tmp_path / "runs" / "r1")

    state = _state_now(DriverResult(
        exit_code=3, error=artio_run_report(state_path), governance_handoff=handoff))

    assert "this dispatch's evidence is for run 'this-dispatch-run'" in state["state_unavailable"]
    assert state["native_run_id"] == "this-dispatch-run"
    assert "guidance" not in state


def test_this_runs_fresh_state_file_is_read(tmp_path) -> None:
    started = datetime.now(timezone.utc) - timedelta(seconds=30)
    state_path = write_run_state(tmp_path / "runs" / "r1")

    state = _state_now(DriverResult(exit_code=3, error=artio_run_report(state_path)), started)

    assert "state_unavailable" not in state
    assert state["state_path"] == str(state_path)
    assert state["pending"] == ["evidence"]


def test_committed_pending_is_its_own_status_on_the_wire(tmp_path) -> None:
    state_path = write_run_state(tmp_path / "runs" / "r1")
    bus = InMemoryBus()
    outcome = final(DriverResult(exit_code=3, error=artio_run_report(state_path)), bus=bus)

    record = bus.poll(TopicNames.outcomes("xogta"), "test")
    assert record is not None
    assert outcome.status is OutcomeStatus.COMMITTED_PENDING
    assert CODEC.decode_outcome(record.value).status is OutcomeStatus.COMMITTED_PENDING
    # A symbol of the contract's status enum, not FAILED refined by a detail.
    raw = schemaless_reader(BytesIO(record.value), CODEC._outcome_schema)
    assert raw["status"] == "COMMITTED_PENDING"
    assert "status_detail" not in raw
    schema = json.loads((ROOT / "schemas/outcome/outcome.avsc").read_text())
    [status] = [field for field in schema["fields"] if field["name"] == "status"]
    assert status["type"]["symbols"] == [item.value for item in OutcomeStatus]


# ── never retried, dependants held, alerts ─────────────────────────────────


def committed_outcome(**overrides) -> Outcome:
    values = dict(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL,
            timestamp=AT,
            source="finance-agent",
            target="master.outcome-consumer",
            project_id="finance",
            tenant_id="xogta",
        ),
        job_id="daily-ledger",
        run_id="run-1",
        status=OutcomeStatus.COMMITTED_PENDING,
        started_at=AT,
        ended_at=AT,
        exit_code=3,
        error="run committed: r1",
    )
    values.update(overrides)
    return Outcome(**values)


def test_a_committed_pending_run_is_never_retried_or_compensated(postgres_dsn) -> None:
    policy = RecoveryPolicy(
        restart=True,
        restart_exit_codes=(3,),
        compensating_job_id="reverse-ledger",
        escalation_channels=("ops-pager",),
    )
    actions = (
        JobAction(ActionEvent.FAILURE, ActionType.RERUN),
        JobAction(ActionEvent.FAILURE, ActionType.FORCE_DOWNSTREAM, {"job_id": "cleanup"}),
        JobAction(ActionEvent.FAILURE, ActionType.SET_SIGNAL, {"signal": "ledger.failed"}),
        JobAction(ActionEvent.SUCCESS, ActionType.SET_SIGNAL, {"signal": "ledger.ready"}),
        JobAction(ActionEvent.FAILURE, ActionType.NOTIFY, {"channel": "ops"}),
    )
    calls = []
    notifications = PostgresNotificationOutbox(postgres_dsn)
    state = PostgresSchedulerStateStore(postgres_dsn)
    executor = PostRunActionExecutor(
        SimpleNamespace(get=lambda project, job: SimpleNamespace(
            actions=actions, job=SimpleNamespace(recovery_policy=policy),
        )),
        PostgresActionExecutionStore(postgres_dsn),
        state,
        rerun_dispatcher=lambda *args: calls.append("rerun"),
        downstream_enqueuer=lambda *args: calls.append("force-downstream"),
        notification_enqueuer=NotificationEnqueuer(notifications),
    )
    value = committed_outcome()

    # Exit 3 matches the restart policy's exit codes, and the job declares a
    # rerun on failure: neither applies to rows that committed.
    assert [action.action_type for action in policy.actions_for(value)] == [ActionType.NOTIFY]
    executor.execute(value)

    assert calls == []
    snapshot = state.current_state()
    assert not snapshot.project_signals
    sent = notifications.list_for_project("finance", 10)
    assert sorted(item.channel for item in sent) == ["ops", "ops-pager"]
    assert all("do not run it again" in item.message for item in sent)


def scheduled(job_id: str, dependencies) -> ScheduledJob:
    return ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name="production",
        job=JobDefinition(
            job_id=job_id,
            name=job_id,
            project_id="finance",
            job_type="batch",
            launch_spec=LaunchSpec(
                runtime_type=RuntimeType.SHELL,
                target_environment_ref="finance-prod",
                execution_mode=ExecutionMode.LOCAL_POD,
                image="ledger:1",
            ),
        ),
        dependencies=dependencies,
    )


@pytest.mark.parametrize("condition", [
    DependencyCondition.SUCCESS, DependencyCondition.DONE, DependencyCondition.FAILURE,
])
def test_dependants_wait_while_a_run_is_committed_pending(condition) -> None:
    dependant = scheduled("ledger-report", (JobDependency(condition, job_id="daily-ledger"),))
    pending = SchedulerState(outcomes={("finance", "daily-ledger"): OutcomeStatus.COMMITTED_PENDING})

    assert not MasterScheduler.dependencies_ready(dependant, AT, pending)
    if condition is not DependencyCondition.FAILURE:
        resolved = SchedulerState(outcomes={("finance", "daily-ledger"): OutcomeStatus.SUCCESS})
        assert MasterScheduler.dependencies_ready(dependant, AT, resolved)


# ── the Master: a missing bundle, a retried bundle, the wrong bundle ───────


def signed_bundle(correlation_id: str, native_run_id: str = NATIVE_RUN_ID, **extra) -> dict:
    stamp = AT.isoformat()
    bundle = {
        "schema_version": "1.1.0",
        "project_id": "finance",
        "dataset_id": "finance.daily-ledger",
        "native_run_id": native_run_id,
        "artifacts": [],
        "dataset_versions": [],
        "evidence_events": [{
            "event_id": native_run_id + ":ingest",
            "tenant_id": "xogta",
            "correlation_id": correlation_id,
            "component_name": "artio-load",
            "component_version": "artio-run/1.8.0",
            "container_image_digest": "sha256:" + "a" * 64,
            "native_run_id": native_run_id,
            "environment_id": "finance-prod",
            "identity_audit_handle": "irsa:finance-runner",
            "operation_type": "INGEST",
            "status": "SUCCEEDED",
            "input_artifact_ids": [],
            "output_artifact_ids": [],
            "consumed_dataset_version_ids": [],
            "produced_dataset_version_ids": [],
            "occurred_at": stamp,
        }],
        "openlineage_events": [],
        "delivery": {"data": "committed", "checkpoint": "published", "rows_must_not_be_resent": True},
        "dq": [
            {"check": "row_count", "verdict": "pass", "detail": "2400 rows"},
            {"check": "volume_vs_previous", "verdict": "indeterminate",
             "reason": "the previous run's manifest cannot be read", "on_fail": "warn"},
            {"check": "schema_drift", "verdict": "not_applicable", "reason": "first run"},
        ],
    }
    bundle.update(extra)
    return bundle


class Master:
    """The Master's stores, API and outcome consumer over one database."""

    def __init__(self, dsn: str) -> None:
        self.registry = PostgresEnvironmentRegistry(dsn)
        self.schedules = PostgresScheduleStore(self.registry, dsn)
        self.states = PostgresSchedulerStateStore(dsn)
        self.outbox = PostgresDispatchOutbox(dsn)
        self.trends = PostgresRunTrendStore(dsn)
        self.projects = PostgresProjectRegistry(dsn)
        self.projects.bind("finance", "xogta", "test")
        datasets = PostgresDatasetRegistry(dsn)
        datasets.register(Dataset(
            dataset_id="finance.daily-ledger", tenant_id="xogta", project_id="finance",
            name="Daily ledger", owner_id="owner", steward_id="steward",
            created_at=AT, updated_at=AT,
        ))
        self.evidence = PostgresEvidenceStore(dsn)
        self.bus = InMemoryBus()
        self.consumer = OutcomeConsumer(
            "xogta", self.bus, CODEC,
            state_sink=self.states,
            governance_importer=GovernanceBundleImporter(datasets, self.evidence, verifier=VERIFIER),
            trend_sink=self.trends,
        )
        self.client = TestClient(create_api(
            self.registry, self.schedules, self.states,
            dispatch_outbox=self.outbox, projects=self.projects, datasets=datasets,
            evidence=self.evidence, trend_store=self.trends,
        ))

    def receive(self, outcome: Outcome) -> None:
        self.bus.publish(TopicNames.outcomes("xogta"), "finance", CODEC.encode(outcome))
        self.consumer.process_once()

    def deliver_queued(self) -> None:
        """What the dispatch publisher does: the queued record onto the bus."""
        record = self.outbox.claim_next(datetime.now(timezone.utc))
        assert record is not None and record.topic == TopicNames.outcomes("xogta")
        self.bus.publish(record.topic, record.key, record.value)
        self.outbox.mark_sent(record.dispatch_id, record.claimed_at, datetime.now(timezone.utc))
        self.consumer.process_once()

    def run(self, run_id: str = "run-1") -> dict:
        response = self.client.get("/projects/finance/runs/" + run_id, headers=headers())
        assert response.status_code == 200
        return response.json()

    def dead_letters(self):
        out = []
        topic = TopicNames.dead_letters("xogta")
        while (record := self.bus.poll(topic, "inspect")) is not None:
            out.append(CODEC.decode_dead_letter(record.value))
            self.bus.acknowledge(record, "inspect")
        return out


def committed_pending_run(master: Master, tmp_path: Path) -> Outcome:
    """A governed run, reported by the Agent, that exited 3 without its bundle."""
    work = work_dispatch()
    plan = governed_plan()
    _, handoff = GovernanceHandoffManager(spool(tmp_path)).prepare_local(plan)
    state_path = write_run_state(tmp_path / "runs" / "r1")
    agent_bus = InMemoryBus()
    outcome = final(
        DriverResult(exit_code=3, error=artio_run_report(state_path), governance_handoff=handoff),
        work=work, bus=agent_bus,
    )
    record = agent_bus.poll(TopicNames.outcomes("xogta"), "test")
    master.bus.publish(record.topic, record.key, record.value)
    master.consumer.process_once()
    return outcome


def test_a_committed_pending_run_shows_what_is_pending(postgres_dsn, tmp_path) -> None:
    master = Master(postgres_dsn)
    outcome = committed_pending_run(master, tmp_path)

    run = master.run(outcome.run_id)
    assert run["status"] == "COMMITTED_PENDING"
    assert run["exit_code"] == 3
    evidence = run["evidence"]
    assert evidence["evidence"] == "PENDING"
    assert evidence["pending"] == ["evidence"]
    assert evidence["native_run_id"] == NATIVE_RUN_ID
    assert evidence["agent_id"] == "finance-agent"
    assert evidence["run_state"]["rows_must_not_be_resent"] is True
    assert "Do not run this window again" in evidence["run_state"]["guidance"]
    assert master.states.current_state().outcomes[("finance", outcome.job_id)] is OutcomeStatus.COMMITTED_PENDING
    assert master.dead_letters() == []


def test_a_retried_bundle_is_ingested_and_the_run_succeeds(postgres_dsn, tmp_path) -> None:
    master = Master(postgres_dsn)
    outcome = committed_pending_run(master, tmp_path)
    bundle = signed_bundle(outcome.envelope.correlation_id)
    bundle_path = tmp_path / "retried.json"
    bundle_path.write_text(json.dumps(bundle))

    # The operator, on the Agent's host: artio-run evidence retry wrote the
    # bundle; the Agent's key signs it.
    submission = evidence_cli.signed_submission(bundle_path, SIGNER)
    response = master.client.post(
        "/projects/finance/runs/{}/evidence".format(outcome.run_id),
        headers=headers(), json=submission,
    )
    assert response.status_code == 202, response.text
    assert response.json()["native_run_id"] == NATIVE_RUN_ID
    # Still pending until the consumer has verified the signature.
    assert master.run(outcome.run_id)["status"] == "COMMITTED_PENDING"

    master.deliver_queued()

    run = master.run(outcome.run_id)
    assert run["status"] == "SUCCESS"
    assert run["exit_code"] == 3
    evidence = run["evidence"]
    assert evidence["evidence"] == "DELIVERED"
    assert evidence["pending"] == []
    assert evidence["delivery"] == {"data": "committed", "checkpoint": "published", "rows_must_not_be_resent": True}
    assert [(item["check"], item["verdict"], item.get("reason")) for item in evidence["dq"]] == [
        ("row_count", "pass", None),
        ("volume_vs_previous", "indeterminate", "the previous run's manifest cannot be read"),
        ("schema_drift", "not_applicable", "first run"),
    ]
    assert master.evidence.get_event("finance", NATIVE_RUN_ID + ":ingest").correlation_id == outcome.envelope.correlation_id
    snapshot = master.states.current_state()
    assert snapshot.outcomes[("finance", outcome.job_id)] is OutcomeStatus.SUCCESS
    # The run's place in time is unchanged: it ended when it ended.
    assert snapshot.outcome_times[("finance", outcome.job_id)] == outcome.ended_at
    day = outcome.ended_at.date()
    assert [(trend.status, trend.run_count) for trend in master.trends.daily("finance", day, day)] == [
        ("SUCCESS", 1)
    ]
    assert master.dead_letters() == []


def test_a_bundle_for_another_run_is_refused(postgres_dsn, tmp_path) -> None:
    master = Master(postgres_dsn)
    outcome = committed_pending_run(master, tmp_path)
    url = "/projects/finance/runs/{}/evidence".format(outcome.run_id)

    for bundle, reason in (
        (signed_bundle(str(uuid4())), "not this run's"),
        (signed_bundle(outcome.envelope.correlation_id, native_run_id="another-run"), "committed as"),
        (signed_bundle(outcome.envelope.correlation_id, evidence_events=[]), "names no run"),
    ):
        response = master.client.post(
            url, headers=headers(), json={"bundle": bundle, "attestation": SIGNER.sign(bundle)},
        )
        assert response.status_code == 422, response.text
        assert reason in response.json()["detail"]

    assert master.outbox.claim_next(datetime.now(timezone.utc)) is None
    assert master.run(outcome.run_id)["status"] == "COMMITTED_PENDING"


def test_a_bundle_not_signed_by_the_agent_that_ran_it_is_quarantined(postgres_dsn, tmp_path) -> None:
    master = Master(postgres_dsn)
    outcome = committed_pending_run(master, tmp_path)
    bundle = signed_bundle(outcome.envelope.correlation_id)
    forged = Ed25519BundleSigner("finance-agent", Ed25519PrivateKey.generate()).sign(bundle)

    response = master.client.post(
        "/projects/finance/runs/{}/evidence".format(outcome.run_id),
        headers=headers(), json={"bundle": bundle, "attestation": forged},
    )
    assert response.status_code == 202
    master.deliver_queued()

    assert master.run(outcome.run_id)["status"] == "COMMITTED_PENDING"
    [dead] = master.dead_letters()
    assert "signature is invalid" in dead.error_message
    # The run says why, and can still be given the right bundle.
    evidence = master.run(outcome.run_id)["evidence"]
    assert evidence["evidence"] == "REJECTED"
    assert "signature is invalid" in evidence["run_state"]["evidence_error"]
    assert evidence["run_state"]["guidance"]


def test_only_a_committed_pending_run_takes_a_delivered_bundle(postgres_dsn) -> None:
    master = Master(postgres_dsn)
    master.receive(committed_outcome(status=OutcomeStatus.FAILED, exit_code=1))
    bundle = signed_bundle(str(uuid4()))

    response = master.client.post(
        "/projects/finance/runs/run-1/evidence",
        headers=headers(), json={"bundle": bundle, "attestation": SIGNER.sign(bundle)},
    )

    assert response.status_code == 409
    assert "only a committed-pending run" in response.json()["detail"]


def test_a_governed_run_shows_its_bundles_delivery_and_dq(postgres_dsn) -> None:
    master = Master(postgres_dsn)
    correlation_id = str(uuid4())
    bundle = signed_bundle(correlation_id)
    master.receive(committed_outcome(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=correlation_id,
            message_type=MessageType.OUTCOME_FINAL, timestamp=AT, source="finance-agent",
            target="master.outcome-consumer", project_id="finance", tenant_id="xogta",
            extra_attributes=json.dumps({EVIDENCE_KEY: {
                "schema_version": "1.0.0", "bundle": bundle, "attestation": SIGNER.sign(bundle),
            }}).encode("utf-8"),
        ),
        status=OutcomeStatus.SUCCESS, exit_code=0,
    ))

    [run] = master.client.get("/projects/finance/runs", headers=headers()).json()
    assert run["status"] == "SUCCESS"
    assert run["evidence"]["evidence"] == "DELIVERED"
    assert run["evidence"]["delivery"]["rows_must_not_be_resent"] is True
    assert {item["verdict"] for item in run["evidence"]["dq"]} == {"pass", "indeterminate", "not_applicable"}


def test_the_agent_signs_a_retried_bundle_as_it_signs_any(tmp_path, monkeypatch) -> None:
    key_path = tmp_path / "agent.pem"
    key_path.write_bytes(SIGNING_KEY.private_bytes(
        serialization.Encoding.PEM, serialization.PrivateFormat.PKCS8, serialization.NoEncryption(),
    ))
    bundle = signed_bundle(str(uuid4()))
    bundle_path = tmp_path / "bundle.json"
    bundle_path.write_text(json.dumps(bundle))
    out = tmp_path / "submission.json"
    monkeypatch.setenv("ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY", str(key_path))
    monkeypatch.setenv("ARTIO_ORCHESTRA_AGENT_ID", "finance-agent")

    assert evidence_cli.main(["sign", str(bundle_path), "--out", str(out)]) == 0

    submission = json.loads(out.read_text())
    assert submission["bundle"] == bundle
    VERIFIER.verify(submission["bundle"], submission["attestation"], "finance-agent")


def test_a_dependency_only_job_runs_once_the_evidence_arrives(postgres_dsn) -> None:
    from tests.unit.test_dependency_slot import _Loop

    store = PostgresSchedulerStateStore(postgres_dsn)
    loop = _Loop(store)
    report = scheduled("ledger-report", (JobDependency(DependencyCondition.SUCCESS, job_id="daily-ledger"),))
    pending = committed_outcome()
    store.record_outcome(pending, evidence={"evidence": "PENDING", "attempt_id": pending.attempt_id})

    # Committed, not finished: no slot, however long it waits.
    assert loop._evaluation_slots(report, AT + timedelta(hours=1))[0] == []

    delivered = replace(
        pending,
        envelope=replace(pending.envelope, message_id=str(uuid4()), timestamp=AT + timedelta(hours=2)),
        status=OutcomeStatus.SUCCESS,
    )
    assert store.resolve_committed_pending(delivered, {"evidence": "DELIVERED"})
    # The slot is the run's own completion, so the report runs for it once.
    assert loop._evaluation_slots(report, AT + timedelta(hours=3))[0] == [AT]
    # And the resolution happens once: the run is no longer committed-pending.
    again = replace(delivered, envelope=replace(delivered.envelope, message_id=str(uuid4())))
    assert not store.resolve_committed_pending(again, {"evidence": "DELIVERED"})
