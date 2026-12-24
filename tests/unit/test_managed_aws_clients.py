import io
import json
from base64 import b64decode

import pytest

from artio_orchestra_agent import (
    GlueManagedClient,
    LambdaManagedClient,
    RemoteStatus,
)


class FakeLambdaClient:
    def __init__(self, function_error=None) -> None:
        self.function_error = function_error
        self.invocations = []

    def invoke(self, **kwargs):
        self.invocations.append(kwargs)
        response = {
            "StatusCode": 200,
            "ResponseMetadata": {"RequestId": "request-1"},
            "Payload": io.BytesIO(b'{"ledger":"complete"}'),
        }
        if self.function_error:
            response["FunctionError"] = self.function_error
        return response


def test_lambda_client_runs_synchronous_lifecycle() -> None:
    service = FakeLambdaClient()
    client = LambdaManagedClient(service)

    handle = client.submit(
        {"function_name": "ledger", "payload": '{"date":"2026-07-29"}'},
        "irsa:lambda-invoker",
        b"opaque",
    )

    assert service.invocations == [
        {
            "FunctionName": "ledger",
            "InvocationType": "RequestResponse",
            "Payload": b'{"date":"2026-07-29"}',
        }
    ]
    assert client.poll_status(handle) is RemoteStatus.SUCCEEDED
    result = client.fetch_result(handle)
    assert result.exit_code == 0
    assert result.outputs == {
        "function_name": "ledger",
        "request_id": "request-1",
        "payload": '{"ledger":"complete"}',
    }
    with pytest.raises(ValueError, match="unknown Lambda"):
        client.fetch_result(handle)


def test_lambda_client_reports_function_error() -> None:
    client = LambdaManagedClient(FakeLambdaClient(function_error="Unhandled"))
    handle = client.submit({"function_name": "ledger"}, "irsa:lambda", b"")

    assert client.poll_status(handle) is RemoteStatus.FAILED
    assert client.fetch_result(handle).error == "Lambda invocation failed: Unhandled"


def test_lambda_client_retries_throttled_invocations() -> None:
    class ThrottledThenSuccess(FakeLambdaClient):
        def __init__(self) -> None:
            super().__init__()
            self.calls = 0

        def invoke(self, **kwargs):
            self.calls += 1
            if self.calls < 3:
                raise RuntimeError("WebserviceError: ThrottlingException: rate exceeded")
            return super().invoke(**kwargs)

    sleeps = []
    service = ThrottledThenSuccess()
    client = LambdaManagedClient(
        service,
        retry=lambda op: __import__(
            "artio_orchestra_agent.provider_retry", fromlist=["call_with_retries"]
        ).call_with_retries(op, sleeper=sleeps.append, jitter=lambda: 0.0),
    )

    handle = client.submit({"function_name": "ledger"}, "irsa:lambda", b"")

    assert service.calls == 3
    assert client.fetch_result(handle).exit_code == 0


def test_glue_reconciliation_scans_paginated_run_history() -> None:
    class PaginatedGlue:
        def __init__(self) -> None:
            self.pages = [
                {
                    "JobRuns": [
                        {"Id": "run-old", "Arguments": {"--artio-orchestra-request-id": "other"}}
                    ]
                },
                {
                    "JobRuns": [
                        {"Id": "run-new", "Arguments": {"--artio-orchestra-request-id": "req-1"}}
                    ]
                },
            ]
            self.tokens = []

        def get_job_runs(self, JobName, MaxResults, NextToken=None):
            self.tokens.append(NextToken)
            page = self.pages.pop(0)
            if self.pages:
                page["NextToken"] = "token-2"
            return page

    glue = PaginatedGlue()
    client = GlueManagedClient(glue)

    handle = client.submit({"job_name": "ledger"}, "irsa:glue", b"", request_id="req-1")

    assert glue.tokens == [None, "token-2"]
    assert json.loads(handle)["run_id"] == "run-new"


def test_lambda_result_survives_agent_restart_through_durable_store(postgres_dsn) -> None:
    from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
    service = FakeLambdaClient()
    store = PostgresManagedResultStore(postgres_dsn)
    client = LambdaManagedClient(service, result_store=store)
    handle = client.submit({"function_name": "ledger"}, "irsa:lambda", b"")
    store.close()

    reopened = PostgresManagedResultStore(postgres_dsn)
    restarted = LambdaManagedClient(service, result_store=reopened)

    assert restarted.poll_status(handle) is RemoteStatus.SUCCEEDED
    result = restarted.fetch_result(handle)
    assert result.exit_code == 0
    assert result.outputs["request_id"] == "request-1"
    # Fetched is not reported: the next Agent process can still read it.
    assert LambdaManagedClient(service, result_store=reopened).fetch_result(handle) == result
    reopened.close()


def test_lambda_client_forwards_artio_orchestra_request_id_in_client_context() -> None:
    service = FakeLambdaClient()
    LambdaManagedClient(service).submit(
        {"function_name": "ledger"},
        "irsa:lambda",
        b"",
        request_id="message-1",
    )

    assert json.loads(b64decode(service.invocations[0]["ClientContext"])) == {
        "custom": {"artio_orchestra_request_id": "message-1"}
    }


def test_lambda_client_rejects_asynchronous_invocation() -> None:
    client = LambdaManagedClient(FakeLambdaClient())

    with pytest.raises(ValueError, match="RequestResponse"):
        client.submit(
            {"function_name": "ledger", "invocation_type": "Event"},
            "irsa:lambda",
            b"",
        )


class FakeGlueClient:
    def __init__(self, state="SUCCEEDED") -> None:
        self.state = state
        self.started = []
        self.stopped = []
        self.runs = []

    def start_job_run(self, **kwargs):
        self.started.append(kwargs)
        self.runs.append(
            {
                "Id": "jr-1",
                "JobName": kwargs["JobName"],
                "Arguments": kwargs.get("Arguments", {}),
            }
        )
        return {"JobRunId": "jr-1"}

    def get_job_runs(self, **kwargs):
        return {
            "JobRuns": [
                run for run in self.runs if run["JobName"] == kwargs["JobName"]
            ]
        }

    def get_job_run(self, **kwargs):
        return {
            "JobRun": {
                "JobRunState": self.state,
                "ErrorMessage": "worker failed" if self.state == "FAILED" else "",
            }
        }

    def batch_stop_job_run(self, **kwargs):
        self.stopped.append(kwargs)


def test_glue_client_runs_job_lifecycle() -> None:
    service = FakeGlueClient()
    client = GlueManagedClient(service)

    handle = client.submit(
        {"job_name": "ledger", "arguments": '{"--date":"2026-07-29"}'},
        "irsa:glue-runner",
        b"opaque",
    )

    assert service.started == [
        {"JobName": "ledger", "Arguments": {"--date": "2026-07-29"}}
    ]
    assert client.poll_status(handle) is RemoteStatus.SUCCEEDED
    assert client.fetch_result(handle).outputs == {
        "job_name": "ledger",
        "run_id": "jr-1",
    }
    client.cancel(handle)
    assert service.stopped == [{"JobName": "ledger", "JobRunIds": ["jr-1"]}]


def test_glue_client_passes_managed_governance_descriptor() -> None:
    service = FakeGlueClient()
    descriptor = {
        "schema_version": "1.0.0",
        "transport": "URI",
        "context": {"dataset_id": "finance.daily-ledger"},
        "context_uri": "s3://governance/context/dispatch-1.json",
        "evidence_uri": "s3://governance/evidence/native-1.json",
    }

    GlueManagedClient(service).submit(
        {"job_name": "ledger"},
        "irsa:glue-runner",
        json.dumps({"artio_orchestra_governance_evidence": descriptor}).encode("utf-8"),
    )

    encoded = service.started[0]["Arguments"]["--artio-orchestra-governance-handoff"]
    assert json.loads(encoded) == descriptor


def test_glue_client_reconciles_request_id_before_starting_another_run() -> None:
    service = FakeGlueClient()
    client = GlueManagedClient(service)
    target = {"job_name": "ledger", "arguments": '{"--date":"2026-07-29"}'}

    first = client.submit(target, "irsa:glue-runner", b"opaque", request_id="message-1")
    second = client.submit(target, "irsa:glue-runner", b"opaque", request_id="message-1")

    assert first == second
    assert len(service.started) == 1
    assert service.started[0]["Arguments"]["--artio-orchestra-request-id"] == "message-1"


def test_glue_client_reserves_request_id_argument() -> None:
    client = GlueManagedClient(FakeGlueClient())

    with pytest.raises(ValueError, match="reserves"):
        client.submit(
            {"job_name": "ledger", "arguments": '{"--artio-orchestra-request-id":"spoof"}'},
            "irsa:glue-runner",
            b"opaque",
            request_id="message-1",
        )


@pytest.mark.parametrize(
    ("state", "expected"),
    [
        ("STARTING", RemoteStatus.PENDING),
        ("RUNNING", RemoteStatus.RUNNING),
        ("SUCCEEDED", RemoteStatus.SUCCEEDED),
        ("FAILED", RemoteStatus.FAILED),
        ("STOPPED", RemoteStatus.CANCELLED),
    ],
)
def test_glue_client_maps_job_states(state, expected) -> None:
    service = FakeGlueClient(state=state)
    client = GlueManagedClient(service)
    handle = client.submit({"job_name": "ledger"}, "irsa:glue", b"")

    assert client.poll_status(handle) is expected


@pytest.mark.parametrize(
    ("client", "target_ref", "message"),
    [
        (LambdaManagedClient(FakeLambdaClient()), {}, "function_name"),
        (GlueManagedClient(FakeGlueClient()), {}, "job_name"),
        (
            GlueManagedClient(FakeGlueClient()),
            {"job_name": "ledger", "arguments": "[]"},
            "JSON object",
        ),
    ],
)
def test_aws_client_rejects_invalid_target_contract(
    client, target_ref, message
) -> None:
    with pytest.raises(ValueError, match=message):
        client.submit(target_ref, "identity", b"")


def test_aws_handles_contain_only_provider_identifiers() -> None:
    lambda_handle = LambdaManagedClient(FakeLambdaClient()).submit(
        {"function_name": "ledger", "payload": '{"secret":"value"}'},
        "irsa:secret-identity",
        b"opaque-job-tail",
    )
    glue_handle = GlueManagedClient(FakeGlueClient()).submit(
        {"job_name": "ledger", "arguments": '{"--secret":"value"}'},
        "irsa:secret-identity",
        b"opaque-job-tail",
    )

    assert json.loads(lambda_handle) == {
        "function_name": "ledger",
        "request_id": "request-1",
    }
    assert json.loads(glue_handle) == {"job_name": "ledger", "run_id": "jr-1"}
    assert "secret" not in lambda_handle + glue_handle
    assert "opaque" not in lambda_handle + glue_handle
