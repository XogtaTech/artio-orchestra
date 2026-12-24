import json
from types import SimpleNamespace

import pytest

from artio_orchestra_agent import AzureFunctionManagedClient, RemoteStatus


class FakeAzureFunctionsClient:
    def __init__(self, status_code=200, text='{"ledger":"complete"}', headers=None):
        self.status_code = status_code
        self.text = text
        self.headers = headers or {"x-functions-execution-id": "azure-function-1"}
        self.requests = []

    def post(self, endpoint, *, json, headers=None):
        request = {"endpoint": endpoint, "json": json}
        if headers is not None:
            request["headers"] = headers
        self.requests.append(request)
        return SimpleNamespace(
            status_code=self.status_code,
            text=self.text,
            headers=self.headers,
        )


def test_azure_function_client_runs_synchronous_lifecycle() -> None:
    service = FakeAzureFunctionsClient()
    client = AzureFunctionManagedClient(service)

    handle = client.submit(
        {
            "http_conn_id": "azure_functions_finance",
            "endpoint": "api/daily-ledger",
            "payload": '{"date":"2026-07-29"}',
        },
        "azure-wi:function-runner",
        b"opaque",
    )

    assert service.requests == [
        {
            "endpoint": "api/daily-ledger",
            "json": {"date": "2026-07-29"},
        }
    ]
    assert client.poll_status(handle) is RemoteStatus.SUCCEEDED
    result = client.fetch_result(handle)
    assert result.exit_code == 0
    assert result.outputs == {
        "endpoint": "api/daily-ledger",
        "invocation_id": "azure-function-1",
        "response": '{"ledger":"complete"}',
    }
    with pytest.raises(ValueError, match="unknown Azure Functions"):
        client.fetch_result(handle)


def test_azure_function_client_reports_http_error() -> None:
    client = AzureFunctionManagedClient(
        FakeAzureFunctionsClient(status_code=500, text="failed")
    )
    handle = client.submit(
        {
            "http_conn_id": "azure_functions_finance",
            "endpoint": "api/daily-ledger",
        },
        "azure-wi:function-runner",
        b"",
    )

    assert client.poll_status(handle) is RemoteStatus.FAILED
    assert client.fetch_result(handle).error == (
        "Azure Functions invocation failed: HTTP 500"
    )


def test_azure_function_result_survives_agent_restart_through_durable_store(postgres_dsn) -> None:
    from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
    service = FakeAzureFunctionsClient()
    store = PostgresManagedResultStore(postgres_dsn)
    client = AzureFunctionManagedClient(service, result_store=store)
    handle = client.submit(
        {
            "http_conn_id": "azure_functions_finance",
            "endpoint": "api/daily-ledger",
        },
        "azure-wi:function-runner",
        b"",
    )
    store.close()

    reopened = PostgresManagedResultStore(postgres_dsn)
    restarted = AzureFunctionManagedClient(service, result_store=reopened)

    assert restarted.poll_status(handle) is RemoteStatus.SUCCEEDED
    result = restarted.fetch_result(handle)
    assert result.exit_code == 0
    assert result.outputs["invocation_id"] == "azure-function-1"
    # Fetched is not reported: the next Agent process can still read it.
    assert AzureFunctionManagedClient(service, result_store=reopened).fetch_result(handle) == result
    reopened.close()


def test_azure_function_forwards_artio_orchestra_idempotency_key() -> None:
    service = FakeAzureFunctionsClient()

    AzureFunctionManagedClient(service).submit(
        {"http_conn_id": "azure_functions", "endpoint": "api/job"},
        "azure-wi:function-runner",
        b"",
        request_id="artio-orchestra-message-1",
    )

    assert service.requests[0]["headers"] == {
        "Idempotency-Key": "artio-orchestra-message-1"
    }


def test_azure_function_client_cancels_cached_result() -> None:
    client = AzureFunctionManagedClient(FakeAzureFunctionsClient())
    handle = client.submit(
        {
            "http_conn_id": "azure_functions_finance",
            "endpoint": "/api/daily-ledger",
        },
        "azure-wi:function-runner",
        b"",
    )

    client.cancel(handle)

    with pytest.raises(ValueError, match="unknown Azure Functions"):
        client.poll_status(handle)


@pytest.mark.parametrize(
    ("target", "message"),
    [
        ({}, "http_conn_id"),
        ({"http_conn_id": "azure_functions"}, "endpoint"),
        ({"http_conn_id": "azure_functions", "endpoint": "/"}, "not be empty"),
        (
            {
                "http_conn_id": "azure_functions",
                "endpoint": "https://functions.example/api/job",
            },
            "relative URL",
        ),
        (
            {
                "http_conn_id": "azure_functions",
                "endpoint": "api/job?code=secret",
            },
            "relative URL",
        ),
        (
            {
                "http_conn_id": "azure_functions",
                "endpoint": "api/job",
                "payload": "not-json",
            },
            "valid JSON",
        ),
        (
            {
                "http_conn_id": "azure_functions",
                "endpoint": "api/job",
                "payload": "[]",
            },
            "JSON object",
        ),
    ],
)
def test_azure_function_client_rejects_invalid_target(target, message) -> None:
    client = AzureFunctionManagedClient(FakeAzureFunctionsClient())

    with pytest.raises(ValueError, match=message):
        client.submit(target, "azure-wi:function", b"")


def test_azure_function_client_requires_provider_invocation_id() -> None:
    client = AzureFunctionManagedClient(
        FakeAzureFunctionsClient(headers={"other": "value"})
    )

    with pytest.raises(RuntimeError, match="no invocation identifier"):
        client.submit(
            {"http_conn_id": "azure_functions", "endpoint": "api/job"},
            "azure-wi:function",
            b"",
        )


def test_azure_function_handle_contains_only_provider_identifiers() -> None:
    client = AzureFunctionManagedClient(FakeAzureFunctionsClient())
    handle = client.submit(
        {
            "http_conn_id": "azure_functions_finance",
            "endpoint": "api/daily-ledger",
            "payload": '{"secret":"value"}',
        },
        "azure-wi:secret-identity",
        b"opaque-job-tail",
    )

    assert json.loads(handle) == {
        "endpoint": "api/daily-ledger",
        "invocation_id": "azure-function-1",
    }
    assert "secret" not in handle
    assert "opaque" not in handle