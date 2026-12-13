import json
from types import SimpleNamespace

import pytest

from artio_orchestra_agent import (
    AzureSynapseManagedClient,
    DatabricksManagedClient,
    DataprocManagedClient,
    EmrManagedClient,
    RemoteStatus,
)


class FakeDatabricksJobs:
    def __init__(self) -> None:
        self.submitted = []
        self.cancelled = []

    def submit(self, **payload):
        self.submitted.append(payload)
        return SimpleNamespace(run_id=42)

    def get_run(self, *, run_id):
        assert run_id == 42
        return SimpleNamespace(
            state=SimpleNamespace(
                life_cycle_state="TERMINATED",
                result_state="SUCCESS",
                state_message="",
            )
        )

    def cancel_run(self, *, run_id):
        self.cancelled.append(run_id)


def test_databricks_client_runs_job_lifecycle() -> None:
    jobs = FakeDatabricksJobs()
    client = DatabricksManagedClient(SimpleNamespace(jobs=jobs))

    handle = client.submit(
        {"json": '{"spark_python_task":{"python_file":"dbfs:/ledger.py"}}'},
        "azure-wi:ledger",
        b"opaque",
    )

    assert handle == "42"
    assert jobs.submitted == [
        {"spark_python_task": {"python_file": "dbfs:/ledger.py"}}
    ]
    assert client.poll_status(handle) is RemoteStatus.SUCCEEDED
    assert client.fetch_result(handle).exit_code == 0
    client.cancel(handle)
    assert jobs.cancelled == [42]


def test_databricks_uses_artio_orchestra_message_id_as_idempotency_token() -> None:
    jobs = FakeDatabricksJobs()

    DatabricksManagedClient(jobs).submit(
        {"json": '{"spark_python_task":{"python_file":"dbfs:/ledger.py"},"idempotency_token":"user-value"}'},
        "azure-wi:ledger",
        b"",
        request_id="artio-orchestra-message-1",
    )

    assert jobs.submitted[0]["idempotency_token"] == "artio-orchestra-message-1"


def test_databricks_passes_managed_governance_descriptor() -> None:
    jobs = FakeDatabricksJobs()
    descriptor = {
        "schema_version": "1.0.0",
        "transport": "URI",
        "context_uri": "dbfs:/governance/context/dispatch-1.json",
        "evidence_uri": "dbfs:/governance/evidence/native-1.json",
    }

    DatabricksManagedClient(jobs).submit(
        {"json": '{"spark_python_task":{"python_file":"dbfs:/ledger.py"}}'},
        "azure-wi:ledger",
        json.dumps({"artio_orchestra_governance_evidence": descriptor}).encode("utf-8"),
    )

    assert jobs.submitted[0]["parameters"][:1] == ["--artio-orchestra-governance-handoff"]
    assert json.loads(jobs.submitted[0]["parameters"][1]) == descriptor


class FakeEmrClient:
    def __init__(self) -> None:
        self.added = []
        self.cancelled = []
        self.steps = []

    def add_job_flow_steps(self, **kwargs):
        self.added.append(kwargs)
        return {"StepIds": ["s-1", "s-2"]}

    def list_clusters(self, **kwargs):
        return {"Clusters": [{"Id": "j-named", "Name": "ledger-cluster"}]}

    def describe_step(self, **kwargs):
        return {"Step": {"Status": {"State": "COMPLETED"}}}

    def cancel_steps(self, **kwargs):
        self.cancelled.append(kwargs)

    def list_steps(self, **kwargs):
        return {"Steps": list(self.steps)}


def test_emr_client_runs_multi_step_lifecycle() -> None:
    service = FakeEmrClient()
    client = EmrManagedClient(service)

    handle = client.submit(
        {"job_flow_id": "j-1", "steps": '[{"Name":"ledger"}]'},
        "irsa:ledger",
        b"opaque",
    )

    assert service.added == [
        {"JobFlowId": "j-1", "Steps": [{"Name": "ledger"}]}
    ]
    assert client.poll_status(handle) is RemoteStatus.SUCCEEDED
    assert client.fetch_result(handle).outputs["step_ids"] == ["s-1", "s-2"]
    client.cancel(handle)
    assert service.cancelled == [
        {"ClusterId": "j-1", "StepIds": ["s-1", "s-2"]}
    ]


def test_emr_client_resolves_cluster_name() -> None:
    service = FakeEmrClient()

    EmrManagedClient(service).submit(
        {"job_flow_name": "ledger-cluster", "steps": '[{"Name":"ledger"}]'},
        "irsa:ledger",
        b"",
    )

    assert service.added[0]["JobFlowId"] == "j-named"


def test_emr_client_reconciles_request_id_before_adding_steps() -> None:
    service = FakeEmrClient()
    client = EmrManagedClient(service)
    target = {
        "job_flow_id": "j-1",
        "steps": '[{"Name":"ledger"},{"Name":"settlement"}]',
    }

    first = client.submit(target, "irsa:ledger", b"", request_id="message-1")
    service.steps.extend(
        {
            "Id": step_id,
            "Name": step["Name"],
        }
        for step_id, step in zip(
            ("s-1", "s-2"), service.added[0]["Steps"], strict=True
        )
    )
    second = client.submit(target, "irsa:ledger", b"", request_id="message-1")

    assert first == second
    assert len(service.added) == 1
    assert service.added[0]["Steps"][0]["Name"].startswith("artio-orchestra-")


class FakeDataprocClient:
    def __init__(self) -> None:
        self.submitted = []
        self.cancelled = []

    def submit_job(self, request):
        self.submitted.append(request)
        return SimpleNamespace(reference=SimpleNamespace(job_id="dp-1"))

    def get_job(self, request):
        return SimpleNamespace(status=SimpleNamespace(state="DONE"))

    def cancel_job(self, request):
        self.cancelled.append(request)


def test_dataproc_client_runs_job_lifecycle() -> None:
    service = FakeDataprocClient()
    client = DataprocManagedClient(service)

    handle = client.submit(
        {
            "project_id": "finance-prod",
            "region": "us-central1",
            "job": '{"placement":{"clusterName":"ledger"}}',
        },
        "gke-wi:ledger",
        b"opaque",
    )

    assert service.submitted[0]["job"]["placement"]["clusterName"] == "ledger"
    assert client.poll_status(handle) is RemoteStatus.SUCCEEDED
    assert client.fetch_result(handle).outputs == {"job_id": "dp-1"}
    client.cancel(handle)
    assert service.cancelled == [
        {"project_id": "finance-prod", "region": "us-central1", "job_id": "dp-1"}
    ]


def test_dataproc_client_uses_environment_project() -> None:
    service = FakeDataprocClient()
    client = DataprocManagedClient(service, project_id="finance-prod")

    client.submit(
        {"region": "us-central1", "job": '{"placement":{"clusterName":"ledger"}}'},
        "gke-wi:ledger",
        b"",
    )

    assert service.submitted[0]["project_id"] == "finance-prod"


def test_dataproc_uses_artio_orchestra_message_id_as_request_id() -> None:
    service = FakeDataprocClient()

    DataprocManagedClient(service).submit(
        {
            "project_id": "finance-prod",
            "region": "us-central1",
            "job": '{"placement":{"clusterName":"ledger"}}',
        },
        "gke-wi:ledger",
        b"",
        request_id="00000000-0000-4000-8000-000000000001",
    )

    assert service.submitted[0]["request_id"] == (
        "00000000-0000-4000-8000-000000000001"
    )


class FakeSynapseBatchClient:
    def __init__(self) -> None:
        self.submitted = []
        self.cancelled = []

    def create_spark_batch_job(self, spark_pool, payload):
        self.submitted.append((spark_pool, payload))
        return SimpleNamespace(id=7)

    def get_spark_batch_job(self, spark_pool, batch_id):
        assert (spark_pool, batch_id) == ("ledger", "7")
        return SimpleNamespace(state="success")

    def cancel_spark_batch_job(self, spark_pool, batch_id):
        self.cancelled.append((spark_pool, batch_id))


def test_synapse_client_runs_batch_lifecycle() -> None:
    service = FakeSynapseBatchClient()
    client = AzureSynapseManagedClient(SimpleNamespace(spark_batch=service))

    handle = client.submit(
        {
            "spark_pool": "ledger",
            "payload": '{"file":"abfss://jobs/ledger.py"}',
        },
        "azure-wi:ledger",
        b"opaque",
    )

    assert service.submitted == [
        ("ledger", {"file": "abfss://jobs/ledger.py"})
    ]
    assert client.poll_status(handle) is RemoteStatus.SUCCEEDED
    assert client.fetch_result(handle).outputs == {"batch_id": "7"}
    client.cancel(handle)
    assert service.cancelled == [("ledger", "7")]


def test_synapse_client_injects_request_id_into_opt_in_payload_field() -> None:
    service = FakeSynapseBatchClient()
    AzureSynapseManagedClient(service).submit(
        {
            "spark_pool": "ledger",
            "payload": '{"configuration":{"date":"2026-07-29"}}',
            "request_id_field": "configuration.artio_orchestra_request_id",
        },
        "azure-wi:ledger",
        b"",
        request_id="message-1",
    )

    assert service.submitted == [
        (
            "ledger",
            {
                "configuration": {
                    "date": "2026-07-29",
                    "artio_orchestra_request_id": "message-1",
                }
            },
        )
    ]


@pytest.mark.parametrize(
    ("client", "target_ref", "message"),
    [
        (DatabricksManagedClient(FakeDatabricksJobs()), {"json": "[]"}, "JSON dict"),
        (EmrManagedClient(FakeEmrClient()), {"job_flow_id": "j-1"}, "steps"),
        (DataprocManagedClient(FakeDataprocClient()), {"region": "us"}, "project_id"),
        (
            AzureSynapseManagedClient(FakeSynapseBatchClient()),
            {"spark_pool": "pool", "payload": "not-json"},
            "valid JSON",
        ),
    ],
)
def test_managed_client_rejects_invalid_target_contract(
    client, target_ref, message
) -> None:
    with pytest.raises(ValueError, match=message):
        client.submit(target_ref, "identity", b"")


def test_provider_handles_are_credential_free() -> None:
    handle = EmrManagedClient(FakeEmrClient()).submit(
        {"job_flow_id": "j-1", "steps": '[{"Name":"ledger"}]'},
        "irsa:secret-identity-reference",
        b"opaque-secret-job-tail",
    )

    assert json.loads(handle) == {
        "cluster_id": "j-1",
        "step_ids": ["s-1", "s-2"],
    }
    assert "identity" not in handle
    assert "opaque" not in handle
