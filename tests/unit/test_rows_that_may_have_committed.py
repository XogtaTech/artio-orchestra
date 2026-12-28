"""A governed run that failed says whether its rows may be sent again, always,
and says that they may only where nothing can have committed.

The Master retries by what the Agent says. Two ways it was wrong: an attempt
that failed by itself answered for an earlier one whose end nobody knows, and
some failures said nothing at all.
"""

import base64
import json
import sys
import time
from dataclasses import replace
from types import SimpleNamespace

import pytest

from artio_orchestra_agent import (
    DriverRegistry,
    DriverResult,
    LocalResourceManager,
    ManagedServiceDriver,
    OutcomeReporter,
    PostgresExecutionStore,
    PreemptionNotice,
    RemoteStatus,
    WorkConsumer,
)
from artio_orchestra_agent.drivers import InterruptibleLocalCommandDriver, JobNotStarted, LocalCommandDriver
from artio_orchestra_agent.governance import EVIDENCE_KEY, GovernanceEvidenceCollector, GovernanceHandoffManager
from artio_orchestra_agent.run_state import RUN_STATE_KEY
from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    CapacityClass,
    ContractCodec,
    ExecutionMode,
    JobAction,
    OutcomeStatus,
    RuntimeResources,
    RuntimeType,
    TriggerContext,
    TriggerType,
)
from artio_orchestra_kafka.kafka_bus import MessageTooLarge
from artio_orchestra_kafka import InMemoryBus, TopicNames
from artio_orchestra_master import run_evidence
from artio_orchestra_master.actions import (
    NotificationEnqueuer,
    PostRunActionExecutor,
    PostgresActionExecutionStore,
)
from artio_orchestra_master.notifications import PostgresNotificationOutbox
from artio_orchestra_master.recovery_policy import RecoveryPolicy
from tests.unit.test_committed_pending import (
    NATIVE_RUN_ID,
    SIGNER,
    Master,
    artio_run_report,
    committed_outcome,
    final,
    signed_bundle,
    spool,
    write_run_state,
)
from tests.unit.test_master_api import headers
from tests.unit.test_resumable_delivery import ROOT, SingleDeliveryBus, work_request

SPECIFICATION = {
    "dataset_id": "finance.daily-ledger", "identity_audit_handle": "irsa:finance-runner",
    "component_version": "2.4.0", "container_image_digest": "sha256:" + "a" * 64, "definition_version": "7",
}
URIS = {"context_uri": "s3://g/context/1.json", "evidence_uri": "s3://g/evidence/1.json"}


def governed(spot: bool = False, code: str = "pass", repeatable: bool = False, **launch):
    request = work_request()
    specification = {**SPECIFICATION, **({"repeatable": True} if repeatable else {}), **(URIS if launch.get("execution_mode") is ExecutionMode.REMOTE else {})}
    resources = RuntimeResources(
        pool="spot", capacity_class=CapacityClass.SPOT_FIRST, fallback_pool="on-demand",
    ) if spot else RuntimeResources()
    return replace(
        request,
        envelope=replace(request.envelope, extra_attributes=json.dumps(
            {"artio_orchestra_governance": specification}).encode()),
        launch_spec=replace(
            request.launch_spec, resources=resources, **{"command": [sys.executable, "-c", code], **launch}),
    )


def agent(bus, driver, store=None, lease=None, identities=None) -> WorkConsumer:
    codec = ContractCodec(ROOT)
    registry = DriverRegistry()
    registry.register(getattr(driver, "runtime_types", driver.SUPPORTED_RUNTIMES), driver)
    return WorkConsumer(
        "finance-agent-a", "xogta", "finance", bus, codec, LocalCommandDriver(),
        OutcomeReporter(
            "finance-agent-a", bus, codec, governance=GovernanceEvidenceCollector(signer=SIGNER), tenant_id="xogta"),
        driver_registry=registry, execution_store=store, lease=lease, credential_sessions=identities,
        local_resources=LocalResourceManager({"spot": 1, "on-demand": 1}),
    )


def publish(bus, request) -> None:
    bus.publish(TopicNames.work("xogta", "finance"), "finance", ContractCodec(ROOT).encode(request))


def to_its_end(consumer: WorkConsumer):
    until = time.monotonic() + 30
    while time.monotonic() < until:
        outcome = consumer.process_once()
        if outcome is not None:
            return outcome
        time.sleep(0.01)
    raise AssertionError("the run did not end")


def state_of(outcome) -> dict:
    assert outcome.status is OutcomeStatus.FAILED
    return json.loads(outcome.envelope.extra_attributes)[RUN_STATE_KEY]


class FailsByItself:
    """A job that fails and says what ``stdout`` says. ``preempted`` takes the machine under its first attempt away."""

    SUPPORTED_RUNTIMES = frozenset({RuntimeType.PYTHON})

    def __init__(self, directory, preempted: bool = False, stdout: str = "", second=None) -> None:
        self._handoffs = GovernanceHandoffManager(spool(directory))
        self._preempted = preempted
        self._stdout = stdout
        self._second = second

    def advance(self, plan):
        if self._preempted:
            self._preempted = False
            return DriverResult(exit_code=143, preemption=PreemptionNotice(reason="reclaimed"))
        if self._second is not None:
            raise self._second
        _, handoff = self._handoffs.prepare_local(plan)
        return DriverResult(
            exit_code=1, error="could not reach the source", outputs={"stdout": self._stdout}, governance_handoff=handoff)

    def cancel(self, message_id: str) -> None:
        pass


# ── an earlier attempt nobody knows the end of ─────────────────────────────


def test_a_first_attempt_that_says_it_committed_nothing_may_be_sent_again(tmp_path, postgres_dsn) -> None:
    run_dir = tmp_path / "runs" / "r1"
    write_run_state(run_dir, data="not_committed", rows_must_not_be_resent=False)
    bus = InMemoryBus()
    publish(bus, governed())

    outcome = to_its_end(agent(bus, FailsByItself(
        tmp_path, stdout="artio-run: run {} started — {}\n".format(NATIVE_RUN_ID, run_dir)),
        PostgresExecutionStore(postgres_dsn)))

    assert state_of(outcome)["rows_must_not_be_resent"] is False


def test_the_attempt_after_another_agent_process_does_not_answer_for_it(tmp_path, postgres_dsn) -> None:
    """Not even when its own run-state.json says that nothing committed."""
    run_dir = tmp_path / "runs" / "r1"
    write_run_state(run_dir, data="not_committed", rows_must_not_be_resent=False, guidance="running it again is safe.")
    bus, request, store = InMemoryBus(), governed(repeatable=True), PostgresExecutionStore(postgres_dsn)
    publish(bus, request)
    store.start(request.envelope.message_id, "run-1", request.launch_spec.runtime_type, request.envelope.timestamp)

    outcome = to_its_end(agent(bus, FailsByItself(
        tmp_path, stdout="artio-run: run {} started — {}\n".format(NATIVE_RUN_ID, run_dir)), store))

    state = state_of(outcome)
    assert state["data"] == "not_committed"
    assert state["rows_must_not_be_resent"] is True
    assert "earlier attempt" in state["guidance"] and "safe" not in state["guidance"]


@pytest.mark.parametrize("second", (None, JobNotStarted("no such program")))
def test_the_attempt_after_a_preemption_does_not_answer_for_the_one_before(tmp_path, second) -> None:
    bus = InMemoryBus()
    publish(bus, governed(spot=True))

    outcome = to_its_end(agent(bus, FailsByItself(tmp_path, preempted=True, second=second)))

    assert state_of(outcome)["rows_must_not_be_resent"] is True


# ── failures that said nothing ─────────────────────────────────────────────

LEAVES_ITS_BUNDLE = """
import json, os, signal, sys
def argument(name): return sys.argv[sys.argv.index(name) + 1]
context, bundle = json.load(open(argument("--artio-orchestra-context"))), json.loads({bundle!r})
json.dump(bundle, open(argument("--evidence-out"), "w"))
{end}
"""


@pytest.mark.parametrize(("end", "rows", "may_have_committed"), (
    ("os.kill(os.getpid(), signal.SIGKILL)", False, True),
    ("sys.exit(1)", True, True),
    ("sys.exit(1)", False, False),
))
def test_a_failed_job_that_left_its_bundle_says_so_too(tmp_path, end, rows, may_have_committed) -> None:
    bundle = signed_bundle("c-1", delivery={
        "data": "committed" if rows else "not_committed", "checkpoint": "pending", "rows_must_not_be_resent": rows})
    bus = InMemoryBus()
    publish(bus, governed(code=LEAVES_ITS_BUNDLE.format(bundle=json.dumps(bundle), end=end)))

    outcome = to_its_end(agent(bus, InterruptibleLocalCommandDriver(
        governance=GovernanceHandoffManager(spool(tmp_path)))))

    assert EVIDENCE_KEY in json.loads(outcome.envelope.extra_attributes)
    assert state_of(outcome)["rows_must_not_be_resent"] is may_have_committed


LEAVES_A_LARGE_BUNDLE = """
import json, sys
bundle = json.loads({bundle!r})
bundle["delivery"]["guidance"] = {letter!r} * ({size} // len({letter!r}.encode()))
path = sys.argv[sys.argv.index("--evidence-out") + 1]
json.dump(bundle, open(path, "w", encoding="utf-8"), ensure_ascii=False)
sys.stdout.reconfigure(encoding="utf-8")
sys.stderr.reconfigure(encoding="utf-8")
sys.stdout.write({letter!r} * 300_000)
sys.stderr.write({letter!r} * 300_000)
sys.exit(1)
"""


@pytest.mark.parametrize("letter", ("a", "\u00e9", "\u20ac"))
def test_a_bundle_and_an_output_outside_ascii_fit_into_one_message_of_kafka(tmp_path, monkeypatch, letter) -> None:
    """Whatever Kafka does not take is never reported, and its run never ends."""
    bundle = signed_bundle("c-1", delivery={"data": "not_committed", "rows_must_not_be_resent": False})
    bus = InMemoryBus()
    publish(bus, governed(code=LEAVES_A_LARGE_BUNDLE.format(bundle=json.dumps(bundle), letter=letter, size=510_000)))
    publish_to = bus.publish

    def limited(topic, key, value):
        if len(value) > 1_000_000:
            raise MessageTooLarge("Message size too large")
        return publish_to(topic, key, value)

    monkeypatch.setattr(bus, "publish", limited)

    outcome = to_its_end(agent(bus, InterruptibleLocalCommandDriver(
        governance=GovernanceHandoffManager(spool(tmp_path)))))

    evidence = json.loads(outcome.envelope.extra_attributes)[EVIDENCE_KEY]
    assert set(evidence["bundle"]["delivery"]["guidance"]) == {letter}
    assert outcome.outputs["stdout"].endswith(letter)


def test_a_job_the_agent_stopped_for_an_error_of_its_own_may_have_committed(tmp_path, postgres_dsn) -> None:
    bus = InMemoryBus()
    publish(bus, governed(code="import time; time.sleep(30)"))
    driver = InterruptibleLocalCommandDriver(governance=GovernanceHandoffManager(spool(tmp_path)))
    consumer = agent(bus, driver, PostgresExecutionStore(postgres_dsn))
    assert consumer.process_once() is None
    advance = driver.advance

    def fails(plan):
        raise OSError("no space left on device")

    driver.advance = fails
    with pytest.raises(OSError):
        consumer.process_once()
    driver.advance = advance

    outcome = to_its_end(consumer)
    assert "lost hold" in outcome.error and outcome.error.endswith("It was not started again")
    assert state_of(outcome)["rows_must_not_be_resent"] is True


def test_a_job_of_two_runs_may_have_committed_the_first(tmp_path) -> None:
    said = ""
    for name, data in (("r1", "committed"), ("r2", "not_committed")):
        write_run_state(tmp_path / name, run_id=name, data=data, rows_must_not_be_resent=data == "committed")
        said += "artio-run: run {} started — {}\n".format(name, tmp_path / name)
    bus = InMemoryBus()
    publish(bus, governed())

    outcome = to_its_end(agent(bus, FailsByItself(tmp_path, stdout=said)))

    assert state_of(outcome)["rows_must_not_be_resent"] is True


@pytest.mark.parametrize("line", (
    "artio-run: run {run} started — {directory}",
    "artio-run: reverse run {run} started — {directory}",
    "12:00:01 INFO artio-run: run {run} started — {directory}",
))
@pytest.mark.parametrize(("data", "may_have_committed"), (("not_committed", False), ("incomplete", True), (None, True)))
def test_a_run_is_recognised_however_it_is_named(tmp_path, line, data, may_have_committed) -> None:
    if data is not None:
        write_run_state(tmp_path / "r1", data=data, rows_must_not_be_resent=may_have_committed)
    bus = InMemoryBus()
    publish(bus, governed())

    outcome = to_its_end(agent(bus, FailsByItself(
        tmp_path, stdout=line.format(run=NATIVE_RUN_ID, directory=tmp_path / "r1"))))

    assert state_of(outcome)["native_run_id"] == NATIVE_RUN_ID
    assert state_of(outcome)["rows_must_not_be_resent"] is may_have_committed


def test_output_that_was_cut_can_hide_a_run(tmp_path) -> None:
    write_run_state(tmp_path / "r1", data="not_committed", rows_must_not_be_resent=False)
    code = (
        "import sys\nprint('artio-run: run {} started — {}')\nprint('x' * 3_000_000)\nsys.exit(1)"
    ).format(NATIVE_RUN_ID, tmp_path / "r1")
    bus = InMemoryBus()
    publish(bus, governed(code=code))

    outcome = to_its_end(agent(bus, InterruptibleLocalCommandDriver(
        governance=GovernanceHandoffManager(spool(tmp_path)))))

    state = state_of(outcome)
    assert (state["data"], state["rows_must_not_be_resent"]) == ("not_committed", True)


def test_a_committed_report_behind_a_prefix_is_read(tmp_path) -> None:
    path = write_run_state(tmp_path / "r1")
    said = "\n".join("12:00:01 job " + line for line in artio_run_report(path).splitlines())

    outcome = final(DriverResult(exit_code=3, error=said))

    assert outcome.status is OutcomeStatus.COMMITTED_PENDING
    assert json.loads(outcome.envelope.extra_attributes)[RUN_STATE_KEY]["data"] == "committed"


class RemoteJob:
    def submit(self, target_ref, identity_ref, extra_attributes, request_id=""):
        return "remote-1"

    def poll_status(self, handle):
        return RemoteStatus.FAILED

    def fetch_result(self, handle):
        return DriverResult(exit_code=1, error="task 7 failed")

    def cancel(self, handle):
        pass


REMOTE = {
    "execution_mode": ExecutionMode.REMOTE, "runtime_type": RuntimeType.DATABRICKS, "command": [],
    "target_ref": {"job_id": "1"},
}


def test_a_failed_remote_job_may_have_committed_and_keeps_its_evidence_descriptor() -> None:
    bus = InMemoryBus()
    publish(bus, governed(**REMOTE))

    outcome = to_its_end(agent(bus, ManagedServiceDriver({RuntimeType.DATABRICKS: RemoteJob()})))

    assert state_of(outcome)["rows_must_not_be_resent"] is True
    assert json.loads(outcome.envelope.extra_attributes)[EVIDENCE_KEY]["evidence_uri"] == URIS["evidence_uri"]


def test_a_remote_job_that_was_never_submitted_may_be_sent_again() -> None:
    class Refuses(RemoteJob):
        def submit(self, *arguments, **keywords):
            raise ValueError("target_ref needs a job_id")

    bus = InMemoryBus()
    publish(bus, governed(**REMOTE))

    outcome = to_its_end(agent(bus, ManagedServiceDriver({RuntimeType.DATABRICKS: Refuses()})))

    assert state_of(outcome)["rows_must_not_be_resent"] is False


# ── the Master: what an Agent leaves unsaid ────────────────────────────────


GOVERNED_JOB = json.dumps({"artio_orchestra_governance": SPECIFICATION}).encode()


def acted_on(dsn: str, outcome, job_attributes: bytes = b"") -> tuple:
    """What a Master does by itself about a failed run, and what it says."""
    calls = []
    notifications = PostgresNotificationOutbox(dsn)
    policy = RecoveryPolicy(restart=True, compensating_job_id="reverse", escalation_channels=("pager",))
    executor = PostRunActionExecutor(
        SimpleNamespace(get=lambda project, job: SimpleNamespace(
            actions=(JobAction(ActionEvent.FAILURE, ActionType.RERUN),),
            job=SimpleNamespace(recovery_policy=policy, extra_attributes=job_attributes),
        )),
        PostgresActionExecutionStore(dsn), None,
        rerun_dispatcher=lambda *arguments: calls.append("rerun"),
        downstream_enqueuer=lambda *arguments: calls.append("compensate"),
        notification_enqueuer=NotificationEnqueuer(notifications),
    )
    executor.execute(outcome)
    return calls, [item.message for item in notifications.list_for_project("finance", 10)]


def failed(attributes: dict = None):
    value = committed_outcome(status=OutcomeStatus.FAILED, exit_code=1, error=None)
    return replace(value, envelope=replace(
        value.envelope, extra_attributes=json.dumps(attributes).encode() if attributes else b""))


@pytest.mark.parametrize(("attributes", "job"), (
    (None, GOVERNED_JOB),
    ({EVIDENCE_KEY: {"schema_version": "1.0.0"}}, b""),
    ({RUN_STATE_KEY: {"bundle_received": False}}, b""),
))
def test_a_governed_run_whose_agent_does_not_say_is_not_sent_again(postgres_dsn, attributes, job) -> None:
    calls, [message] = acted_on(postgres_dsn, failed(attributes), job)

    assert calls == []
    assert "may have committed rows" in message


@pytest.mark.parametrize(("attributes", "job"), (
    (None, b""),
    (None, b"not json"),
    ({RUN_STATE_KEY: {"rows_must_not_be_resent": False, "bundle_received": True}}, GOVERNED_JOB),
))
def test_an_ungoverned_run_and_one_that_committed_nothing_are_sent_again(postgres_dsn, attributes, job) -> None:
    assert "rerun" in acted_on(postgres_dsn, failed(attributes), job)[0]


@pytest.mark.parametrize("said", (None, False))
def test_a_failed_runs_own_bundle_can_say_that_its_rows_must_not_be_resent(postgres_dsn, said) -> None:
    master = Master(postgres_dsn)
    seen = []
    master.consumer._action_executor = SimpleNamespace(execute=seen.append)
    value = failed()
    bundle = signed_bundle(value.envelope.correlation_id)
    attributes = {EVIDENCE_KEY: {"schema_version": "1.0.0", "bundle": bundle, "attestation": SIGNER.sign(bundle)}}
    if said is not None:
        attributes[RUN_STATE_KEY] = {"rows_must_not_be_resent": said, "bundle_received": True}

    master.receive(replace(value, envelope=replace(value.envelope, extra_attributes=json.dumps(attributes).encode())))

    [acted] = seen
    assert run_evidence.may_have_committed(acted)
    evidence = master.run()["evidence"]
    assert evidence["evidence"] == "DELIVERED"
    assert evidence["run_state"]["rows_must_not_be_resent"] is True


def test_a_failed_run_whose_evidence_is_refused_says_it_as_well() -> None:
    refused = run_evidence.rejected(failed({EVIDENCE_KEY: {"schema_version": "1.0.0"}}), "no such dataset")

    assert run_evidence.run_state(refused)["rows_must_not_be_resent"] is True


# ── a job without governance ───────────────────────────────────────────────


@pytest.mark.parametrize(("data", "may_have_committed"), (("not_committed", False), ("incomplete", True)))
@pytest.mark.parametrize("ended", (
    {"exit_code": 1}, {"exit_code": -9}, {"exit_code": 1, "interrupted": True},
))
def test_an_ungoverned_artio_run_job_is_taken_at_its_word(tmp_path, ended, data, may_have_committed) -> None:
    write_run_state(tmp_path / "r1", data=data, rows_must_not_be_resent=may_have_committed)

    outcome = final(DriverResult(outputs={
        "stdout": "artio-run: run {} started — {}\n".format(NATIVE_RUN_ID, tmp_path / "r1")}, **ended))

    assert state_of(outcome)["rows_must_not_be_resent"] is may_have_committed
    assert run_evidence.may_have_committed(outcome) is may_have_committed
    assert run_evidence.summary(outcome, None)["evidence"] == "NOT_REQUESTED"


def test_any_other_job_says_nothing_of_rows_and_is_retried_as_configured() -> None:
    outcome = final(DriverResult(exit_code=-9, outputs={"stdout": "rows in"}))

    assert outcome.envelope.extra_attributes == b""
    assert not run_evidence.may_have_committed(outcome)


# ── a file watch whose run was started before ──────────────────────────────


def watching(directory, request):
    return replace(request, trigger_context=TriggerContext(
        trigger_type=TriggerType.FILE_WATCH, triggered_at=request.envelope.timestamp,
        scheduled_for=request.envelope.timestamp,
        details={"watch_path": str(directory), "file_pattern": "*.csv", "timeout": "1"}))


def test_a_watch_that_expires_after_its_run_was_started_is_not_skipped(tmp_path, postgres_dsn) -> None:
    """The first process released it on a file that has gone since."""
    bus, store = InMemoryBus(), PostgresExecutionStore(postgres_dsn)
    request = watching(tmp_path, governed(repeatable=True))
    publish(bus, request)
    store.start(request.envelope.message_id, "run-1", request.launch_spec.runtime_type, request.envelope.timestamp)

    outcome = to_its_end(agent(bus, FailsByItself(tmp_path), store))

    assert state_of(outcome)["rows_must_not_be_resent"] is True
    assert "how it ended is not known" in outcome.error and "timed out" in outcome.error


def test_nor_is_it_when_another_dispatch_of_the_job_is_watching(tmp_path, postgres_dsn, monkeypatch) -> None:
    bus, store = SingleDeliveryBus(), PostgresExecutionStore(postgres_dsn)
    waits, started = (watching(tmp_path, governed(repeatable=True)) for _ in range(2))
    publish(bus, waits)
    consumer = agent(bus, FailsByItself(tmp_path), store)
    assert consumer.process_once() is None
    store.start(started.envelope.message_id, "run-1", started.launch_spec.runtime_type, started.envelope.timestamp)

    monkeypatch.setattr(consumer, "_acknowledge", lambda record: None)  # this bus takes them in order only

    outcome = consumer._start_or_wait(started, None)

    assert state_of(outcome)["rows_must_not_be_resent"] is True


def test_a_watch_nothing_came_of_is_skipped(tmp_path, postgres_dsn) -> None:
    bus = InMemoryBus()
    publish(bus, watching(tmp_path, governed()))

    outcome = to_its_end(agent(bus, FailsByItself(tmp_path), PostgresExecutionStore(postgres_dsn)))

    assert outcome.status is OutcomeStatus.SKIPPED


# ── a job that is declared repeatable ──────────────────────────────────────

REPEATABLE_JOB = json.dumps({"artio_orchestra_governance": {**SPECIFICATION, "repeatable": True}}).encode()


@pytest.mark.parametrize(("attributes", "job", "again"), (
    ({RUN_STATE_KEY: {"rows_must_not_be_resent": True, "repeatable": True}}, REPEATABLE_JOB, True),
    ({RUN_STATE_KEY: {"rows_must_not_be_resent": True, "repeatable": True}}, GOVERNED_JOB, True),  # changed since
    ({RUN_STATE_KEY: {"rows_must_not_be_resent": True, "repeatable": False}}, REPEATABLE_JOB, False),
    (None, REPEATABLE_JOB, True),  # from an Agent that doesn't know the declaration
))
def test_a_repeatable_job_is_retried_as_configured_whatever_it_committed(postgres_dsn, attributes, job, again) -> None:
    calls, _ = acted_on(postgres_dsn, failed(attributes), job)

    assert ("rerun" in calls) is again


def test_the_agent_reports_what_the_job_declared(tmp_path) -> None:
    for repeatable in (True, False):
        bus = InMemoryBus()
        publish(bus, governed(spot=True, repeatable=repeatable))
        state = state_of(to_its_end(agent(bus, FailsByItself(tmp_path, preempted=True))))
        assert (state["repeatable"], state["rows_must_not_be_resent"]) == (repeatable, True)


def test_the_alert_says_how_to_start_the_run_again_on_purpose(postgres_dsn) -> None:
    value = failed({RUN_STATE_KEY: {
        "rows_must_not_be_resent": True, "repeatable": False, "bundle_received": False, "evidence": "failed",
        "evidence_error": "it may still be running, as process 4711 on host-b"}})
    _, [message] = acted_on(postgres_dsn, replace(value, outputs={"param.business_date": "2026-12-26", "stdout": "x"}))

    for part in ("left no evidence: it may still be running, as process 4711", "look in the destination",
                 "business_date=2026-12-26", "Run now", "POST /projects/finance/jobs/daily-ledger/runs"):
        assert part in message


def test_the_master_checks_the_declaration_and_the_audit_log_names_who_made_it(postgres_dsn) -> None:
    master = Master(postgres_dsn)
    environment = {
        "environment_id": "prod", "name": "Production", "kind": "K8S_CLUSTER", "region": "eu",
        "runtime_identity_ref": "irsa:finance", "serving_agents": ["finance-agent"]}
    created = master.client.post("/projects/finance/environments", json=environment, headers=headers())
    assert created.status_code in (200, 201), created.text

    def job(**governance):
        return {
            "job_id": "ledger", "name": "Ledger", "job_type": "batch",
            "launch_spec": {"runtime_type": "SHELL", "target_environment_ref": "prod", "execution_mode": "LOCAL_POD",
                            "command": ["true"], "image": "host"},
            "extra_attributes_base64": base64.b64encode(json.dumps(
                {"artio_orchestra_governance": {**SPECIFICATION, **governance}}).encode()).decode()}

    refused = master.client.post("/projects/finance/jobs", json=job(repeatable="yes"), headers=headers())
    assert refused.status_code == 422 and "repeatable must be true or false" in refused.text
    assert master.client.post("/projects/finance/jobs", json=job(), headers=headers()).status_code == 201
    for version, repeatable in ((1, True), (2, True), (3, False)):
        answer = master.client.put(
            "/projects/finance/jobs/ledger", params={"expected_version": version},
            json=job(repeatable=repeatable), headers=headers())
        assert answer.status_code == 200, answer.text

    paths = [record["path"] for record in master.client.get("/projects/finance/audit", headers=headers()).json()]
    assert sorted(path for path in paths if "jobs" in path) == sorted([
        "/projects/finance/jobs", "/projects/finance/jobs", "/projects/finance/jobs/ledger",
        "/projects/finance/jobs/ledger?repeatable=true", "/projects/finance/jobs/ledger?repeatable=false"])
