import time
from dataclasses import replace
from datetime import datetime, timezone
from uuid import uuid4

import pytest

from artio_orchestra_agent import DriverResult, GenericDagInterpreter, ManagedServiceDriver, RemoteStatus
from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore
from artio_orchestra_core import (
    Envelope,
    ExecutionMode,
    LaunchSpec,
    MessageType,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)


NOW = datetime(2026, 7, 28, 20, 0, tzinfo=timezone.utc)


class FakeManagedClient:
    def __init__(self, statuses, result=None) -> None:
        self.statuses = list(statuses)
        self.result = result or DriverResult(exit_code=0, outputs={"run": "complete"})
        self.submissions = []
        self.polls = []
        self.fetches = []
        self.cancellations = []

    def submit(self, target_ref, identity_ref, extra_attributes, request_id=""):
        self.submissions.append(
            (dict(target_ref), identity_ref, extra_attributes, request_id)
        )
        return "remote-run-42"

    def poll_status(self, handle):
        self.polls.append(handle)
        return self.statuses.pop(0)

    def fetch_result(self, handle):
        self.fetches.append(handle)
        return self.result

    def cancel(self, handle):
        self.cancellations.append(handle)


def remote_plan(runtime_type=RuntimeType.DATABRICKS):
    now = datetime(2026, 7, 28, 20, 0, tzinfo=timezone.utc)
    work = WorkDispatch(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=now,
            source="master.scheduler",
            target="finance-agent-a",
            project_id="finance",
            tenant_id="xogta",
            extra_attributes=b'{"date":"2026-07-28"}',
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.PYTHON,
            target_environment_ref="prod-cloud",
            execution_mode=ExecutionMode.LOCAL_POD,
            image="unused-for-remote",
            runtime_identity_ref="irsa:ledger-runner",
        ),
        trigger_context=TriggerContext(trigger_type=TriggerType.EVENT, triggered_at=now),
    )
    return GenericDagInterpreter().interpret(
        replace(
            work,
            launch_spec=replace(
                work.launch_spec,
                runtime_type=runtime_type,
                execution_mode=ExecutionMode.REMOTE,
                image=None,
                target_ref={"workspace": "finance", "job_id": "ledger"},
            ),
        )
    )


def test_remote_driver_submits_once_and_resumes_until_terminal() -> None:
    client = FakeManagedClient(
        [RemoteStatus.PENDING, RemoteStatus.RUNNING, RemoteStatus.SUCCEEDED]
    )
    driver = ManagedServiceDriver({RuntimeType.DATABRICKS: client})
    plan = remote_plan()

    assert driver.advance(plan) is None
    assert driver.advance(plan) is None
    result = driver.advance(plan)

    assert result == client.result
    assert client.submissions == [
        (
            {"workspace": "finance", "job_id": "ledger"},
            "irsa:ledger-runner",
            plan.extra_attributes,
            plan.message_id,
        )
    ]
    assert client.polls == ["remote-run-42"] * 3
    assert client.fetches == ["remote-run-42"]


def test_remote_driver_restores_persisted_handle_without_resubmitting(postgres_dsn) -> None:
    plan = remote_plan()
    first_store = PostgresExecutionStore(postgres_dsn)
    first_store.start(plan.message_id, "run-1", plan.runtime_type, NOW)
    first_client = FakeManagedClient([RemoteStatus.RUNNING])
    assert ManagedServiceDriver(
        {RuntimeType.DATABRICKS: first_client}, first_store
    ).advance(plan) is None
    first_store.close()

    second_store = PostgresExecutionStore(postgres_dsn)
    second_client = FakeManagedClient([RemoteStatus.SUCCEEDED])
    result = ManagedServiceDriver(
        {RuntimeType.DATABRICKS: second_client}, second_store
    ).advance(plan)

    assert result == second_client.result
    assert second_client.submissions == []
    assert second_client.polls == ["remote-run-42"]


def test_remote_driver_reuses_request_id_when_handle_persistence_crashes(postgres_dsn) -> None:
    plan = remote_plan()

    class FailOnceExecutionStore(PostgresExecutionStore):
        def __init__(self, dsn):
            super().__init__(dsn)
            self.fail_attachment = True

        def attach_remote_handle(self, message_id, runtime_type, handle):
            if self.fail_attachment:
                self.fail_attachment = False
                raise RuntimeError("simulated crash before handle persistence")
            return super().attach_remote_handle(message_id, runtime_type, handle)

    store = FailOnceExecutionStore(postgres_dsn)
    store.start(plan.message_id, "run-1", plan.runtime_type, NOW)
    client = FakeManagedClient([RemoteStatus.RUNNING, RemoteStatus.RUNNING])

    with pytest.raises(RuntimeError, match="before handle persistence"):
        ManagedServiceDriver({RuntimeType.DATABRICKS: client}, store).advance(plan)

    assert store.get(plan.message_id).remote_handle is None
    assert ManagedServiceDriver(
        {RuntimeType.DATABRICKS: client}, store
    ).advance(plan) is None
    assert [submission[3] for submission in client.submissions] == [
        plan.message_id,
        plan.message_id,
    ]
    assert store.get(plan.message_id).remote_handle == "remote-run-42"


@pytest.mark.parametrize("question", ("poll_status", "fetch_result"))
def test_a_question_the_service_does_not_answer_does_not_end_the_job(question) -> None:
    client = FakeManagedClient([RemoteStatus.SUCCEEDED] * 3)
    answer = getattr(client, question)
    failures = [ConnectionError("network"), PermissionError("403")]

    def fails_twice(handle):
        if failures:
            raise failures.pop(0)
        return answer(handle)

    setattr(client, question, fails_twice)
    driver, plan = ManagedServiceDriver({RuntimeType.DATABRICKS: client}, ask_again_seconds=0.0), remote_plan()

    assert [driver.advance(plan) for _ in range(3)] == [None, None, client.result]
    assert (len(client.submissions), client.cancellations) == (1, [])


class Unanswering(FakeManagedClient):
    def __init__(self, *errors) -> None:
        super().__init__([])
        self.errors = list(errors)

    def poll_status(self, handle):
        self.polls.append(handle)
        raise self.errors.pop(0) if len(self.errors) > 1 else self.errors[0]


@pytest.mark.parametrize(("error", "limits", "said"), (
    (LookupError("404: no such run"), {"refused_seconds": 0.0}, "does not know"),
    (PermissionError("AccessDenied"), {"refused_seconds": 0.0}, "does not let"),
    (ValueError("unknown Lambda execution handle"), {"refused_seconds": 0.0}, "does not know"),
    (ConnectionError("network"), {"unanswered_seconds": 0.0}, "has not answered"),
))
def test_a_run_whose_service_will_not_say_how_it_ended_is_ended(error, limits, said) -> None:
    driver = ManagedServiceDriver(
        {RuntimeType.DATABRICKS: Unanswering(error)}, ask_again_seconds=0.0,
        **{"refused_seconds": 1e9, "unanswered_seconds": 1e9, **limits})

    result = driver.advance(remote_plan())

    assert result.exit_code == 1
    assert said in result.error and "may still be running there" in result.error


def test_one_refusal_between_failures_of_the_network_does_not_end_a_run() -> None:
    client = Unanswering(LookupError("404"), ConnectionError("network"))
    driver, plan = ManagedServiceDriver({RuntimeType.DATABRICKS: client}, ask_again_seconds=0.0, refused_seconds=0.05), remote_plan()
    until = time.monotonic() + 0.2

    while time.monotonic() < until:
        assert driver.advance(plan) is None


def test_a_service_that_does_not_answer_is_not_asked_at_every_turn() -> None:
    class Silent(FakeManagedClient):
        def poll_status(self, handle):
            self.polls.append(handle)
            raise ConnectionError("network")

    client = Silent([])
    driver, plan = ManagedServiceDriver({RuntimeType.DATABRICKS: client}), remote_plan()

    assert [driver.advance(plan) for _ in range(5)] == [None] * 5
    assert len(client.polls) == 1

    driver.cancel(plan.message_id)
    assert client.cancellations == ["remote-run-42"]


def test_remote_failure_maps_success_shaped_provider_result_to_failure() -> None:
    client = FakeManagedClient([RemoteStatus.FAILED])
    driver = ManagedServiceDriver({RuntimeType.DATABRICKS: client})

    result = driver.advance(remote_plan())

    assert result is not None
    assert result.exit_code == 1
    assert result.error == "remote execution failed"


def test_remote_driver_cancels_active_handle_idempotently() -> None:
    client = FakeManagedClient([RemoteStatus.RUNNING])
    driver = ManagedServiceDriver({RuntimeType.DATABRICKS: client})
    plan = remote_plan()
    assert driver.advance(plan) is None

    driver.cancel(plan.message_id)
    driver.cancel(plan.message_id)

    assert client.cancellations == ["remote-run-42"]


@pytest.mark.parametrize("runtime_type", [RuntimeType.DATAPROC, RuntimeType.AZURE_SYNAPSE])
def test_managed_spark_runtime_uses_shared_remote_lifecycle(runtime_type) -> None:
    client = FakeManagedClient([RemoteStatus.SUCCEEDED])
    driver = ManagedServiceDriver({runtime_type: client})

    result = driver.advance(remote_plan(runtime_type))

    assert result == client.result
    assert driver.runtime_types == (runtime_type,)
