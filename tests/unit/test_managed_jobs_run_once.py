"""A service is asked to run a job once, and what it says of it is not taken
for more than it is."""

import json
from types import SimpleNamespace

import pytest

from artio_orchestra_agent import AzureFunctionManagedClient, GlueManagedClient, LambdaManagedClient, ManagedServiceDriver, PostgresExecutionStore, RemoteStatus
from artio_orchestra_agent.managed_gcp_clients import CloudFunctionManagedClient
from artio_orchestra_agent.managed_spark_clients import AzureSynapseManagedClient, DataprocManagedClient, EmrManagedClient
from artio_orchestra_agent.provider_retry import SubmissionUnknown, call_with_retries
from artio_orchestra_core import OutcomeStatus, RuntimeType
from artio_orchestra_kafka import InMemoryBus
from tests.unit.test_rows_that_may_have_committed import REMOTE, agent, governed, publish, state_of


def quick(operation):
    return call_with_retries(operation, sleeper=lambda _: None)


class Refusal(Exception):
    """As botocore's ClientError."""

    def __init__(self, code: str, status: int) -> None:
        super().__init__("An error occurred ({}) when calling https://service.example: {}".format(code, status))
        self.response = {"Error": {"Code": code}, "ResponseMetadata": {"HTTPStatusCode": status}}


class Service:
    """Takes what it is sent, and then answers with an error."""

    def __init__(self, *errors) -> None:
        self.taken, self._errors = [], list(errors)

    def _take(self, *arguments, **keywords):
        self.taken.append(keywords or arguments)
        if self._errors:
            raise self._errors.pop(0)
        return SimpleNamespace(id=7)

    invoke = post = call_function = create_spark_batch_job = _take


ONCE_ONLY = (
    (RuntimeType.LAMBDA, LambdaManagedClient, {"function_name": "load"}),
    (RuntimeType.AZURE_FUNCTIONS, AzureFunctionManagedClient, {"http_conn_id": "c", "endpoint": "api/load"}),
    (RuntimeType.AZURE_SYNAPSE, AzureSynapseManagedClient, {"spark_pool": "p", "payload": '{"file": "x"}'}),
    (RuntimeType.CLOUD_FUNCTION, CloudFunctionManagedClient, {"project_id": "p", "location": "l", "function_id": "f"}),
)


@pytest.mark.parametrize("error", (Refusal("ServiceException", 500), TimeoutError("no answer: 504")))
@pytest.mark.parametrize(("runtime", "client", "target"), ONCE_ONLY)
def test_a_service_that_would_run_it_again_is_not_asked_twice(postgres_dsn, runtime, client, target, error) -> None:
    """The rows were loaded, and then came an error 500."""
    service, bus = Service(error), InMemoryBus()
    subject = client(service, **({} if client is CloudFunctionManagedClient else {"retry": quick}))
    publish(bus, governed(**{**REMOTE, "runtime_type": runtime, "target_ref": target}))
    store = PostgresExecutionStore(postgres_dsn)

    outcome = agent(bus, ManagedServiceDriver({runtime: subject}, execution_store=store), store).process_once()

    assert len(service.taken) == 1
    assert state_of(outcome)["rows_must_not_be_resent"] is True
    assert "did not say whether it took the job" in outcome.error and "service.example" not in outcome.error


def test_one_that_was_turned_away_is_sent_again() -> None:
    service = Service(Refusal("TooManyRequestsException", 429))

    with pytest.raises(SubmissionUnknown):  # the second is taken, and its answer has no id
        LambdaManagedClient(SimpleNamespace(
            invoke=lambda **request: service.invoke(**request) and {}), retry=quick).submit({"function_name": "f"}, "", b"")

    assert len(service.taken) == 2


class Glue:
    def __init__(self) -> None:
        self.runs = []

    def start_job_run(self, **request):
        self.runs.append({"Id": "jr_{}".format(len(self.runs)), "Arguments": request["Arguments"]})
        if len(self.runs) == 1:
            raise Refusal("InternalServiceException: InternalError", 500)
        return {"JobRunId": self.runs[-1]["Id"]}

    def get_job_runs(self, **_):
        return {"JobRuns": self.runs}


def test_a_glue_job_that_was_started_with_an_error_500_is_found() -> None:
    service = Glue()

    handle = GlueManagedClient(service, retry=quick).submit({"job_name": "load"}, "", b"", request_id="m-1")

    assert len(service.runs) == 1 and json.loads(handle)["run_id"] == "jr_0"


class Emr:
    def __init__(self, states=()) -> None:
        self.steps, self.states = [], dict(states)

    def add_job_flow_steps(self, JobFlowId, Steps):
        self.steps = [{"Id": "s-{}".format(len(self.steps)), "Name": step["Name"]} for step in Steps] + self.steps
        # Others were added since: fifty to a page, the newest first.
        self.steps = [{"Id": "o-{}".format(n), "Name": "other"} for n in range(60)] + self.steps
        raise Refusal("InternalServerError", 500)

    def list_steps(self, ClusterId, Marker="0"):
        end = int(Marker) + 50
        return {"Steps": self.steps[int(Marker):end], **({"Marker": str(end)} if end < len(self.steps) else {})}

    def describe_step(self, ClusterId, StepId):
        return {"Step": {"Status": {"State": self.states[StepId]}}}


def test_emr_steps_that_were_added_with_an_error_500_are_found() -> None:
    service = Emr()

    handle = EmrManagedClient(service, retry=quick).submit(
        {"job_flow_id": "j-1", "steps": '[{"Name": "load"}]'}, "", b"", request_id="m-1")

    assert json.loads(handle)["step_ids"] == ["s-0"] and len(service.steps) == 61


@pytest.mark.parametrize(("second", "status"), (
    ("PENDING", RemoteStatus.RUNNING), ("RUNNING", RemoteStatus.RUNNING),
    ("COMPLETED", RemoteStatus.FAILED), ("CANCELLED", RemoteStatus.FAILED),
))
def test_emr_steps_are_over_when_all_are(second, status) -> None:
    """With ActionOnFailure CONTINUE the cluster goes on after one that failed."""
    client = EmrManagedClient(Emr({"s-1": "FAILED", "s-2": second}))

    assert client.poll_status('{"cluster_id": "j-1", "step_ids": ["s-1", "s-2"]}') is status


@pytest.mark.parametrize("state", ("ATTEMPT_FAILURE", "CANCEL_STARTED"))
def test_a_dataproc_job_that_goes_on_has_not_failed(state) -> None:
    client = DataprocManagedClient(SimpleNamespace(
        get_job=lambda request: SimpleNamespace(status=SimpleNamespace(state=state))))

    assert client.poll_status('{"project_id": "p", "region": "r", "job_id": "j"}') is RemoteStatus.RUNNING


def test_work_that_was_only_accepted_is_no_success() -> None:
    client = AzureFunctionManagedClient(SimpleNamespace(post=lambda *_, **__: SimpleNamespace(
        status_code=202, text='{"statusQueryGetUri": "..."}', headers={"x-ms-request-id": "r-1"})))

    handle = client.submit({"http_conn_id": "c", "endpoint": "api/start"}, "", b"")

    assert client.poll_status(handle) is RemoteStatus.FAILED
    assert "did not say how it ended" in client.fetch_result(handle).error


@pytest.mark.parametrize("error", (Refusal("EntityNotFoundException", 400), Refusal("AccessDeniedException", 400)))
def test_a_job_that_the_service_refuses_ends_its_run_and_not_the_agent(postgres_dsn, error) -> None:
    def refuse(**_):
        raise error

    bus = InMemoryBus()
    publish(bus, governed(**{**REMOTE, "runtime_type": RuntimeType.GLUE, "target_ref": {"job_name": "misspelt"}}))
    store = PostgresExecutionStore(postgres_dsn)
    client = GlueManagedClient(SimpleNamespace(start_job_run=refuse), retry=quick)

    outcome = agent(bus, ManagedServiceDriver({RuntimeType.GLUE: client}, execution_store=store), store).process_once()

    assert outcome.status is OutcomeStatus.FAILED
    assert outcome.error == "the service refused to start the job (Refusal {})".format(error.response["Error"]["Code"])
