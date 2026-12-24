import json
from types import SimpleNamespace

import pytest

from artio_orchestra_agent import CloudFunctionManagedClient, DataflowManagedClient, RemoteStatus


class FakeCloudFunctionsClient:
    def __init__(self, error="") -> None:
        self.error = error
        self.requests = []

    def call_function(self, *, request):
        self.requests.append(request)
        return SimpleNamespace(
            execution_id="function-execution-1",
            result='{"ledger":"complete"}',
            error=self.error,
        )


def test_cloud_function_client_runs_synchronous_lifecycle() -> None:
    service = FakeCloudFunctionsClient()
    client = CloudFunctionManagedClient(service)

    handle = client.submit(
        {
            "project_id": "finance-prod",
            "location": "us-central1",
            "function_id": "daily-ledger",
            "input_data": '{"date":"2026-07-29"}',
        },
        "gke-wi:function-runner",
        b"opaque",
    )

    assert service.requests == [
        {
            "name": "projects/finance-prod/locations/us-central1/functions/daily-ledger",
            "data": '{"date":"2026-07-29"}',
        }
    ]
    assert client.poll_status(handle) is RemoteStatus.SUCCEEDED
    result = client.fetch_result(handle)
    assert result.exit_code == 0
    assert result.outputs == {
        "function_id": "daily-ledger",
        "execution_id": "function-execution-1",
        "result": '{"ledger":"complete"}',
    }
    with pytest.raises(ValueError, match="unknown Cloud Functions"):
        client.fetch_result(handle)


def test_cloud_function_result_survives_agent_restart_through_durable_store(postgres_dsn) -> None:
    from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore

    def client():
        return CloudFunctionManagedClient(
            FakeCloudFunctionsClient(), "finance-prod", result_store=PostgresManagedResultStore(postgres_dsn))

    handle = client().submit({"location": "us-central1", "function_id": "ledger"}, "gke-wi:runner", b"")
    restarted = client()
    assert restarted.poll_status(handle) is RemoteStatus.SUCCEEDED
    result = restarted.fetch_result(handle)
    assert result.outputs["result"] == '{"ledger":"complete"}'
    # Fetched or cancelled is not reported: the next Agent process can still read it.
    restarted.cancel(handle)
    assert client().fetch_result(handle) == result


def test_cloud_function_client_reports_function_error() -> None:
    client = CloudFunctionManagedClient(
        FakeCloudFunctionsClient(error="function failed")
    )
    handle = client.submit(
        {
            "project_id": "finance-prod",
            "location": "us-central1",
            "function_id": "daily-ledger",
        },
        "gke-wi:function-runner",
        b"",
    )

    assert client.poll_status(handle) is RemoteStatus.FAILED
    assert client.fetch_result(handle).error == "function failed"


def test_cloud_function_passes_managed_governance_descriptor() -> None:
    service = FakeCloudFunctionsClient()
    descriptor = {
        "schema_version": "1.0.0",
        "transport": "URI",
        "context": {"dataset_id": "finance.daily-ledger"},
        "context_uri": "gs://governance/context/dispatch-1.json",
        "evidence_uri": "gs://governance/evidence/native-1.json",
    }

    CloudFunctionManagedClient(service).submit(
        {
            "project_id": "finance-prod",
            "location": "us-central1",
            "function_id": "daily-ledger",
        },
        "gke-wi:function-runner",
        json.dumps({"artio_orchestra_governance_evidence": descriptor}).encode("utf-8"),
    )

    assert json.loads(service.requests[0]["data"])["artio_orchestra_governance_handoff"] == descriptor


def test_cloud_function_client_injects_request_id_into_opt_in_input_field() -> None:
    service = FakeCloudFunctionsClient()
    CloudFunctionManagedClient(service).submit(
        {
            "project_id": "finance-prod",
            "location": "us-central1",
            "function_id": "daily-ledger",
            "input_data": '{"job":{"date":"2026-07-29"}}',
            "request_id_field": "job.artio_orchestra_request_id",
        },
        "gke-wi:function-runner",
        b"",
        request_id="message-1",
    )

    assert json.loads(service.requests[0]["data"]) == {
        "job": {"date": "2026-07-29", "artio_orchestra_request_id": "message-1"}
    }


def test_cloud_function_client_uses_environment_project_and_cancels_cache() -> None:
    service = FakeCloudFunctionsClient()
    client = CloudFunctionManagedClient(service, project_id="finance-prod")
    handle = client.submit(
        {"location": "us-central1", "function_id": "daily-ledger"},
        "gke-wi:function-runner",
        b"",
    )

    client.cancel(handle)

    assert service.requests[0]["name"].startswith("projects/finance-prod/")
    with pytest.raises(ValueError, match="unknown Cloud Functions"):
        client.poll_status(handle)


@pytest.mark.parametrize(
    ("target", "message"),
    [
        ({"location": "us", "function_id": "fn"}, "project_id"),
        ({"project_id": "p", "function_id": "fn"}, "location"),
        ({"project_id": "p", "location": "us"}, "function_id"),
        (
            {"project_id": "p", "location": "us", "function_id": "other/fn"},
            "resource segment",
        ),
    ],
)
def test_cloud_function_client_rejects_invalid_target(target, message) -> None:
    client = CloudFunctionManagedClient(FakeCloudFunctionsClient())

    with pytest.raises(ValueError, match=message):
        client.submit(target, "gke-wi:function", b"")


def test_cloud_function_handle_contains_only_provider_identifiers() -> None:
    client = CloudFunctionManagedClient(FakeCloudFunctionsClient())
    handle = client.submit(
        {
            "project_id": "finance-prod",
            "location": "us-central1",
            "function_id": "daily-ledger",
            "input_data": '{"secret":"value"}',
        },
        "gke-wi:secret-identity",
        b"opaque-job-tail",
    )

    assert json.loads(handle) == {
        "project_id": "finance-prod",
        "location": "us-central1",
        "function_id": "daily-ledger",
        "execution_id": "function-execution-1",
    }
    assert "secret" not in handle
    assert "opaque" not in handle


class FakeFlexTemplatesClient:
    def __init__(self) -> None:
        self.requests = []

    def launch_flex_template(self, *, request):
        self.requests.append(request)
        return SimpleNamespace(job=SimpleNamespace(id="df-1"))


class FakeJobsClient:
    def __init__(self, state="JOB_STATE_DONE") -> None:
        self.state = state
        self.get_requests = []
        self.update_requests = []
        self.jobs = []

    def get_job(self, *, request):
        self.get_requests.append(request)
        return SimpleNamespace(current_state=self.state)

    def update_job(self, *, request):
        self.update_requests.append(request)

    def list_jobs(self, *, request):
        return SimpleNamespace(jobs=self.jobs)


def target_ref():
    return {
        "project_id": "finance-prod",
        "location": "us-central1",
        "body": json.dumps(
            {
                "launchParameter": {
                    "jobName": "daily-ledger",
                    "containerSpecGcsPath": "gs://templates/ledger.json",
                    "parameters": {"date": "2026-07-29"},
                    "environment": {
                        "tempLocation": "gs://finance-temp/dataflow",
                        "additionalUserLabels": {"cost-center": "finance_ops"},
                    },
                }
            }
        ),
    }


def test_dataflow_client_runs_flex_template_lifecycle() -> None:
    flex = FakeFlexTemplatesClient()
    jobs = FakeJobsClient()
    client = DataflowManagedClient(flex, jobs)

    handle = client.submit(
        target_ref(),
        "gke-wi:dataflow-runner",
        b"opaque",
    )

    assert flex.requests == [
        {
            "project_id": "finance-prod",
            "location": "us-central1",
            "launch_parameter": {
                "job_name": "daily-ledger",
                "container_spec_gcs_path": "gs://templates/ledger.json",
                "parameters": {"date": "2026-07-29"},
                "environment": {
                    "temp_location": "gs://finance-temp/dataflow",
                    "additional_user_labels": {"cost-center": "finance_ops"},
                },
            },
        }
    ]
    assert client.poll_status(handle) is RemoteStatus.SUCCEEDED
    assert client.fetch_result(handle).outputs == {"job_id": "df-1"}
    client.cancel(handle)
    assert jobs.update_requests == [
        {
            "project_id": "finance-prod",
            "location": "us-central1",
            "job_id": "df-1",
            "job": {"requested_state": "JOB_STATE_CANCELLED"},
        }
    ]


def test_dataflow_client_uses_environment_project() -> None:
    flex = FakeFlexTemplatesClient()
    client = DataflowManagedClient(
        flex,
        FakeJobsClient(),
        project_id="finance-prod",
    )
    target = target_ref()
    target.pop("project_id")

    client.submit(target, "gke-wi:dataflow", b"")

    assert flex.requests[0]["project_id"] == "finance-prod"


def test_dataflow_client_reconciles_request_id_before_launching_another_job() -> None:
    flex = FakeFlexTemplatesClient()
    jobs = FakeJobsClient()
    client = DataflowManagedClient(flex, jobs)
    target = target_ref()

    first = client.submit(target, "gke-wi:dataflow", b"", request_id="message-1")
    jobs.jobs.append(SimpleNamespace(name="artio-orchestra-", id="df-1"))

    job_name = flex.requests[0]["launch_parameter"]["job_name"]
    jobs.jobs[0].name = job_name
    second = client.submit(target, "gke-wi:dataflow", b"", request_id="message-1")

    assert first == second
    assert len(flex.requests) == 1
    assert job_name.startswith("artio-orchestra-")


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ("JOB_STATE_QUEUED", RemoteStatus.PENDING),
        ("JOB_STATE_RUNNING", RemoteStatus.RUNNING),
        ("JOB_STATE_DRAINING", RemoteStatus.RUNNING),
        ("JOB_STATE_DONE", RemoteStatus.SUCCEEDED),
        ("JOB_STATE_DRAINED", RemoteStatus.SUCCEEDED),
        ("JOB_STATE_CANCELLED", RemoteStatus.CANCELLED),
        ("JOB_STATE_FAILED", RemoteStatus.FAILED),
    ],
)
def test_dataflow_client_maps_job_states(state, expected) -> None:
    jobs = FakeJobsClient(state=state)
    client = DataflowManagedClient(FakeFlexTemplatesClient(), jobs)
    handle = client.submit(target_ref(), "gke-wi:dataflow", b"")

    assert client.poll_status(handle) is expected


@pytest.mark.parametrize(
    ("target", "message"),
    [
        ({"location": "us-central1", "body": "{}"}, "project_id"),
        ({"project_id": "p", "body": "{}"}, "location"),
        (
            {"project_id": "p", "location": "us", "body": "not-json"},
            "valid JSON",
        ),
        (
            {"project_id": "p", "location": "us", "body": "{}"},
            "launchParameter",
        ),
    ],
)
def test_dataflow_client_rejects_invalid_target_contract(target, message) -> None:
    client = DataflowManagedClient(FakeFlexTemplatesClient(), FakeJobsClient())

    with pytest.raises(ValueError, match=message):
        client.submit(target, "gke-wi:dataflow", b"")


def test_dataflow_handle_contains_only_provider_identifiers() -> None:
    client = DataflowManagedClient(FakeFlexTemplatesClient(), FakeJobsClient())

    handle = client.submit(
        target_ref(),
        "gke-wi:secret-identity",
        b"opaque-job-tail",
    )

    assert json.loads(handle) == {
        "project_id": "finance-prod",
        "location": "us-central1",
        "job_id": "df-1",
    }
    assert "template" not in handle
    assert "identity" not in handle
    assert "opaque" not in handle