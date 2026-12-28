from base64 import b64encode
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

from fastapi.testclient import TestClient

from artio_orchestra_core import (
    CancelExecution,
    ChildHeartbeat,
    ContractCodec,
    Envelope,
    ExecutionMode,
    LaunchSpec,
    MessageType,
    Outcome,
    OutcomeStatus,
    RuntimeType,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)
from artio_orchestra_master.api import create_api
from artio_orchestra_master.audit import PostgresAuditStore
from artio_orchestra_master.dispatch_outbox import DispatchRecord, PostgresDispatchOutbox
from artio_orchestra_master.heartbeats import PostgresHeartbeatStore
from artio_orchestra_master.postgres_registry import PostgresEnvironmentRegistry
from artio_orchestra_master.notifications import Notification, PostgresNotificationOutbox
from artio_orchestra_master.run_requests import PostgresRunRequestStore
from artio_orchestra_master.schedule_store import PostgresScheduleStore
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from artio_orchestra_master.retention import RetentionReport, PostgresRetentionMetrics
from artio_orchestra_master.reporting import PostgresReportStore
from artio_orchestra_master.metering import PostgresWorkloadMeter
from artio_orchestra_master.impact_analysis import ImpactReport, ImpactedConsumer, ImpactedDataset
from artio_orchestra_master.sla_prediction import SlaBacktest, SlaPrediction


def payload(name="Finance Kubernetes"):
    return {
        "environment_id": "finance-prod",
        "name": name,
        "kind": "K8S_CLUSTER",
        "region": "us-east-1",
        "runtime_identity_ref": "irsa:finance-runtime",
        "serving_agents": ["finance-agent-a"],
        "endpoints": {"kubernetes": "https://cluster.internal"},
    }


def headers(project_id="finance", operator_id="rajesh", roles="artio-orchestra-admins"):
    values = {"X-Artio-Orchestra-Project-ID": project_id}
    if operator_id is not None:
        values["X-Artio-Orchestra-Operator-ID"] = operator_id
    if roles is not None:
        # Settings endpoints require the administrator role; the rest ignore
        # it. Tests about the role itself live in test_settings_authorization.
        values["X-Artio-Orchestra-Operator-Roles"] = roles
    return values


def test_run_impact_endpoint_uses_authenticated_project_scope() -> None:
    class Analyzer:
        calls = []

        def analyze(self, project_id, correlation_id, authorized_projects, max_depth):
            self.calls.append((project_id, correlation_id, authorized_projects, max_depth))
            return ImpactReport(
                project_id,
                correlation_id,
                (ImpactedConsumer(1, "finance", "event-1", "databricks", "run-1", ("raw-v1",)),),
                (ImpactedDataset(1, "finance", "gold", "gold-v1", "alice", "sally", "HIGH"),),
            )

    analyzer = Analyzer()
    client = TestClient(create_api(impact_analyzer=analyzer))

    response = client.get(
        "/projects/finance/runs/01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f/impact",
        headers=headers(),
        params={"max_depth": 3},
    )

    assert response.status_code == 200
    assert response.json()["consumers"][0]["component_name"] == "databricks"
    assert analyzer.calls == [(
        "finance",
        "01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f",
        frozenset({"finance"}),
        3,
    )]
    assert client.get(
        "/projects/finance/runs/run-1/impact", headers=headers("risk")
    ).status_code == 403


def test_sla_prediction_endpoint_returns_quantile_completion_times() -> None:
    class Trends:
        def sla_observations(self, project_id, job_id):
            assert (project_id, job_id) == ("finance", "daily-ledger")
            return ["observation"]

    class Predictor:
        def predict(self, history, started_at, input_volume, upstream_completion_ms):
            assert history == ["observation"]
            assert (input_volume, upstream_completion_ms) == (250000, 90000)
            return SlaPrediction(
                started_at + timedelta(minutes=8),
                started_at + timedelta(minutes=12),
                480,
                720,
                40,
            )

        def backtest(self, history):
            return SlaBacktest(20, 0.9)

    client = TestClient(create_api(trend_store=Trends(), sla_predictor=Predictor()))
    response = client.get(
        "/projects/finance/jobs/daily-ledger/sla-prediction",
        headers=headers(),
        params={
            "started_at": "2026-08-02T10:00:00Z",
            "input_volume": 250000,
            "upstream_completion_ms": 90000,
        },
    )

    assert response.status_code == 200
    assert response.json()["p90_complete_at"] == "2026-08-02T10:12:00+00:00"
    coverage = client.get(
        "/projects/finance/jobs/daily-ledger/sla-backtest", headers=headers()
    )
    assert coverage.json() == {"predictions": 20, "p90_coverage": 0.9}


def test_health_endpoints_separate_process_liveness_from_dependency_readiness() -> None:
    def failed_check():
        raise RuntimeError("database unavailable")

    client = TestClient(create_api(readiness_checks={
        "database": failed_check,
        "projection": lambda: None,
    }))

    assert client.get("/health/live").json() == {"status": "live"}
    response = client.get("/health/ready")
    assert response.status_code == 503
    assert response.json() == {
        "detail": {"status": "not-ready", "failed": ["database"]},
    }

    ready = TestClient(create_api(readiness_checks={"database": lambda: None}))
    assert ready.get("/health/ready").json() == {"status": "ready"}


def test_api_uses_configured_repository_root_for_contracts(monkeypatch) -> None:
    monkeypatch.setenv("ARTIO_ORCHESTRA_REPOSITORY_ROOT", str(Path(__file__).parents[2]))

    application = create_api()

    assert application.title == "Artio Orchestra Master API"


def test_metrics_endpoint_exposes_retention_counters(postgres_dsn) -> None:
    metrics = PostgresRetentionMetrics(postgres_dsn)
    metrics.record(
        RetentionReport({"scheduler_runs": 4}),
        datetime(2026, 7, 30, 12, 0, tzinfo=timezone.utc),
    )
    client = TestClient(create_api(retention_metrics=metrics))

    response = client.get("/metrics")

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/plain")
    assert "artio_orchestra_retention_rows_purged_total 4" in response.text


def job_payload(job_id, dependencies=(), priority=50):
    return {
        "job_id": job_id,
        "name": job_id.replace("-", " ").title(),
        "job_type": "batch",
        "launch_spec": {
            "runtime_type": "PYTHON",
            "target_environment_ref": "finance-prod",
            "execution_mode": "LOCAL_POD",
            "image": "registry.example/finance:latest",
            "command": ["python", "-m", job_id.replace("-", "_")],
        },
        "dependencies": list(dependencies),
        "priority": priority,
        "timeout_seconds": 600,
        "extra_attributes_base64": b64encode(b'\x00\xff{"owner":"job"}').decode("ascii"),
    }


def schedule_payload(group_id="daily-close"):
    return {
        "tenant_id": "xogta",
        "child_airflow_ref": "finance-child",
        "environment_name": "production",
        "time_trigger": {
            "time_zone": "America/New_York",
            "cron": "0 9 * * 1-5",
            "days_of_week": [0, 1, 2, 3, 4],
            "business_calendar_id": "us-business-days",
        },
        "dependency_logic": "ALL",
        "local_trigger_details": {"watch_path": "/landing", "file_pattern": "*.ready"},
        "group_id": group_id,
        "earliest_start": "2026-07-31T13:00:00Z",
        "latest_start": "2026-07-31T14:00:00Z",
        "must_complete_by": "2026-07-31T15:00:00Z",
        "misfire_policy": "RUN_ONCE",
    }


def calendar_payload():
    return {
        "calendar_id": "us-business-days",
        "time_zone": "America/New_York",
        "working_weekdays": [0, 1, 2, 3, 4],
        "holidays": ["2026-07-03"],
        "additional_business_days": [],
    }


def test_environment_crud_and_optimistic_versioning(postgres_dsn) -> None:
    client = TestClient(create_api(PostgresEnvironmentRegistry(postgres_dsn)))
    collection = "/projects/finance/environments"
    item = collection + "/finance-prod"

    created = client.post(collection, headers=headers(), json=payload())
    assert created.status_code == 201
    assert created.json()["project_id"] == "finance"
    assert created.json()["version"] == 1

    assert client.get(collection, headers=headers()).json() == [created.json()]
    assert client.get(item, headers=headers()).json() == created.json()

    updated = client.put(
        item + "?expected_version=1",
        headers=headers(),
        json=payload("Finance Kubernetes v2"),
    )
    assert updated.status_code == 200
    assert updated.json()["name"] == "Finance Kubernetes v2"
    assert updated.json()["version"] == 2

    conflict = client.put(
        item + "?expected_version=1",
        headers=headers(),
        json=payload("stale update"),
    )
    assert conflict.status_code == 409
    assert conflict.json()["detail"] == "environment version conflict"


def test_environment_api_enforces_project_scope_and_path_identity(postgres_dsn) -> None:
    client = TestClient(create_api(PostgresEnvironmentRegistry(postgres_dsn)))
    collection = "/projects/finance/environments"
    item = collection + "/finance-prod"
    assert client.post(collection, headers=headers(), json=payload()).status_code == 201

    assert client.get(collection, headers=headers("other-project")).status_code == 403
    assert client.get(item, headers=headers("other-project")).status_code == 403

    mismatched = payload()
    mismatched["environment_id"] = "different"
    response = client.put(
        item + "?expected_version=1",
        headers=headers(),
        json=mismatched,
    )
    assert response.status_code == 400
    assert response.json()["detail"] == "environment ID mismatch"


def test_child_heartbeat_api_reads_kafka_projection_by_project(postgres_dsn) -> None:
    store = PostgresHeartbeatStore(postgres_dsn)
    store.record(ChildHeartbeat(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.CHILD_HEARTBEAT,
            timestamp=datetime(2026, 7, 29, 12, 0, tzinfo=timezone.utc),
            source="finance-agent-a",
            target="master.heartbeat-consumer",
            project_id="finance",
            tenant_id="xogta",
        ),
        child_airflow_ref="finance-child",
        airflow_version="3.2.2",
        executor="KubernetesExecutor",
        triggerer_enabled=True,
        generic_dag_version="1.0.0",
    ))
    client = TestClient(create_api(PostgresEnvironmentRegistry(postgres_dsn), heartbeats=store))

    response = client.get(
        "/projects/finance/child-airflows/heartbeats",
        headers=headers(),
    )

    assert response.status_code == 200
    assert response.json() == [{
        "project_id": "finance",
        "child_airflow_ref": "finance-child",
        "agent_id": "finance-agent-a",
        "reported_at": "2026-07-29T12:00:00Z",
        "airflow_version": "3.2.2",
        "executor": "KubernetesExecutor",
        "triggerer_enabled": True,
        "generic_dag_version": "1.0.0",
        "paused_since": None,
        "paused_reason": None,
    }]
    assert client.get(
        "/projects/other/child-airflows/heartbeats",
        headers=headers("other"),
    ).json() == []


def test_child_airflow_health_summarizes_routed_children(monkeypatch, postgres_dsn) -> None:
    now = datetime.now(timezone.utc)
    store = PostgresHeartbeatStore(postgres_dsn)
    for child_ref, reported_at in (
        ("healthy-child", now - timedelta(seconds=30)),
        ("paused-child", now - timedelta(seconds=30)),
        ("stale-child", now - timedelta(seconds=120)),
    ):
        store.record(ChildHeartbeat(
            envelope=Envelope(
                message_id=str(uuid4()),
                correlation_id=str(uuid4()),
                message_type=MessageType.CHILD_HEARTBEAT,
                timestamp=reported_at,
                source=child_ref + "-agent",
                target="master.heartbeat-consumer",
                project_id="finance",
                tenant_id="xogta",
                extra_attributes=b"" if child_ref == "healthy-child" else json.dumps({"artio_orchestra_paused": {
                    "since": reported_at.isoformat(), "reason": "the database does not answer"}}).encode(),
            ),
            child_airflow_ref=child_ref,
            airflow_version="3.2.2",
            executor="KubernetesExecutor",
            triggerer_enabled=True,
            generic_dag_version="1.0.0",
        ))

    class ScheduleProjection:
        def scheduled_jobs(self):
            return [
                SimpleNamespace(
                    child_airflow_ref=child_ref,
                    job=SimpleNamespace(project_id="finance"),
                )
                for child_ref in ("unreported-child", "stale-child", "paused-child", "healthy-child")
            ]

    monkeypatch.setenv("ARTIO_ORCHESTRA_HEARTBEAT_STALE_SECONDS", "90")
    client = TestClient(create_api(
        PostgresEnvironmentRegistry(postgres_dsn),
        schedules=ScheduleProjection(),
        heartbeats=store,
    ))

    response = client.get(
        "/projects/finance/child-airflows/health",
        headers=headers(),
    )

    assert response.status_code == 200
    body = response.json()
    assert body["stale_after_seconds"] == 90
    assert (body["healthy"], body["paused"], body["stale"], body["unreported"]) == (1, 1, 1, 1)
    assert [child["status"] for child in body["children"]] == [
        "HEALTHY", "PAUSED", "STALE", "UNREPORTED",
    ]
    assert body["children"][1]["paused_reason"] == "the database does not answer"
    assert body["children"][0]["agent_id"] == "healthy-child-agent"
    assert body["children"][3]["reported_at"] is None
    assert client.get(
        "/projects/finance/child-airflows/health",
        headers=headers("other"),
    ).status_code == 403


def test_child_airflow_health_rejects_invalid_stale_threshold(monkeypatch, postgres_dsn) -> None:
    monkeypatch.setenv("ARTIO_ORCHESTRA_HEARTBEAT_STALE_SECONDS", "0")

    try:
        create_api(PostgresEnvironmentRegistry(postgres_dsn))
        raise AssertionError("expected invalid heartbeat threshold")
    except ValueError as error:
        assert str(error) == "ARTIO_ORCHESTRA_HEARTBEAT_STALE_SECONDS must be positive"


def test_job_crud_preserves_opaque_tail_and_rolls_back_cycles(postgres_dsn) -> None:
    client = TestClient(create_api(PostgresEnvironmentRegistry(postgres_dsn)))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    collection = "/projects/finance/jobs"

    first = client.post(collection, headers=headers(), json=job_payload("extract-ledger"))
    assert first.status_code == 201
    assert first.json()["extra_attributes_base64"] == job_payload("extract-ledger")[
        "extra_attributes_base64"
    ]
    second = client.post(
        collection,
        headers=headers(),
        json=job_payload("daily-ledger", dependencies=("extract-ledger",)),
    )
    assert second.status_code == 201
    assert [item["job_id"] for item in client.get(collection, headers=headers()).json()] == [
        "daily-ledger",
        "extract-ledger",
    ]

    cycle = client.put(
        collection + "/extract-ledger?expected_version=1",
        headers=headers(),
        json=job_payload("extract-ledger", dependencies=("daily-ledger",)),
    )
    assert cycle.status_code == 409
    assert "cycle" in cycle.json()["detail"]
    unchanged = client.get(collection + "/extract-ledger", headers=headers()).json()
    assert unchanged["dependencies"] == []
    assert unchanged["version"] == 1

    updated = client.put(
        collection + "/daily-ledger?expected_version=1",
        headers=headers(),
        json=job_payload("daily-ledger", dependencies=("extract-ledger",), priority=90),
    )
    assert updated.status_code == 200
    assert updated.json()["priority"] == 90
    assert updated.json()["version"] == 2

    disabled_payload = job_payload(
        "daily-ledger", dependencies=("extract-ledger",), priority=90
    )
    disabled_payload["enabled"] = False
    disabled = client.put(
        collection + "/daily-ledger?expected_version=2",
        headers=headers(),
        json=disabled_payload,
    )
    assert disabled.status_code == 200
    assert disabled.json()["enabled"] is False
    assert disabled.json()["version"] == 3
    assert disabled.json()["launch_spec"]["command"] == ["python", "-m", "daily_ledger"]
    assert disabled.json()["extra_attributes_base64"] == disabled_payload[
        "extra_attributes_base64"
    ]


def test_job_domain_validation_is_returned_to_the_client(postgres_dsn) -> None:
    client = TestClient(create_api(PostgresEnvironmentRegistry(postgres_dsn)))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    invalid = job_payload("missing-image")
    invalid["launch_spec"]["image"] = None

    response = client.post(
        "/projects/finance/jobs", headers=headers(), json=invalid
    )

    assert response.status_code == 422
    assert response.json()["detail"] == "local-pod execution requires an image"


def test_v1_job_definition_fixture_remains_compatible(postgres_dsn) -> None:
    client = TestClient(create_api(PostgresEnvironmentRegistry(postgres_dsn)))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    fixture_path = Path(__file__).parents[1] / "fixtures" / "job-definition-v1.json"
    definition = json.loads(fixture_path.read_text(encoding="utf-8"))

    created = client.post(
        "/projects/finance/jobs",
        headers=headers(),
        json=definition,
    )

    assert created.status_code == 201
    persisted = created.json()
    assert persisted["job_id"] == definition["job_id"]
    assert persisted["launch_spec"]["image"] == definition["launch_spec"]["image"]
    assert persisted["launch_spec"]["resources"]["cpu"] == "1"
    assert persisted["recovery_policy"] == definition["recovery_policy"]
    assert persisted["extra_attributes_base64"] == definition["extra_attributes_base64"]


def test_job_api_rejects_invalid_tail_and_cross_project_access(postgres_dsn) -> None:
    client = TestClient(create_api(PostgresEnvironmentRegistry(postgres_dsn)))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    job = job_payload("daily-ledger")
    job["extra_attributes_base64"] = "not base64!"

    invalid = client.post("/projects/finance/jobs", headers=headers(), json=job)
    assert invalid.status_code == 422
    assert "valid base64" in invalid.json()["detail"]
    assert client.get("/projects/finance/jobs", headers=headers("marketing")).status_code == 403


def test_delegation_grants_are_project_scoped_and_revocable(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    client = TestClient(create_api(registry))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    endpoint = "/projects/finance/environments/finance-prod/delegation-grants"
    identity_ref = "irsa:finance-backfill"

    granted = client.post(endpoint, headers=headers(), json={"identity_ref": identity_ref})
    assert granted.status_code == 204
    assert registry.is_identity_granted("finance-prod", "finance", identity_ref) is True

    assert client.post(
        endpoint,
        headers=headers("marketing"),
        json={"identity_ref": "irsa:marketing"},
    ).status_code == 403

    revoked = client.delete(endpoint, headers=headers(), params={"identity_ref": identity_ref})
    assert revoked.status_code == 204
    assert registry.is_identity_granted("finance-prod", "finance", identity_ref) is False

    default_identity = client.delete(
        endpoint,
        headers=headers(),
        params={"identity_ref": "irsa:finance-runtime"},
    )
    assert default_identity.status_code == 409


def test_schedule_crud_is_project_scoped_and_versioned(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/calendars", headers=headers(), json=calendar_payload())
    client.post(
        "/projects/finance/jobs",
        headers=headers(),
        json=job_payload("daily-ledger"),
    )
    endpoint = "/projects/finance/jobs/daily-ledger/schedule"

    created = client.post(endpoint, headers=headers(), json=schedule_payload())
    assert created.status_code == 201
    assert created.json()["version"] == 1
    assert created.json()["time_trigger"]["cron"] == "0 9 * * 1-5"
    assert created.json()["earliest_start"] == "2026-07-31T13:00:00Z"

    listed = client.get("/projects/finance/schedules", headers=headers())
    assert listed.status_code == 200
    assert listed.json() == [created.json()]
    assert client.get(endpoint, headers=headers("marketing")).status_code == 403

    updated = client.put(
        endpoint + "?expected_version=1",
        headers=headers(),
        json=schedule_payload("month-end"),
    )
    assert updated.status_code == 200
    assert updated.json()["group_id"] == "month-end"
    assert updated.json()["version"] == 2

    conflict = client.put(
        endpoint + "?expected_version=1",
        headers=headers(),
        json=schedule_payload("stale"),
    )
    assert conflict.status_code == 409
    assert conflict.json()["detail"] == "schedule version conflict"

    stale_delete = client.delete(endpoint + "?expected_version=1", headers=headers())
    assert stale_delete.status_code == 409
    deleted = client.delete(endpoint + "?expected_version=2", headers=headers())
    assert deleted.status_code == 204
    assert client.get(endpoint, headers=headers()).status_code == 404
    assert client.delete(endpoint + "?expected_version=2", headers=headers("marketing")).status_code == 403


def test_schedule_rejects_unknown_business_calendar(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("daily-ledger"))

    rejected = client.post(
        "/projects/finance/jobs/daily-ledger/schedule",
        headers=headers(),
        json=schedule_payload(),
    )

    assert rejected.status_code == 404
    assert "unknown business calendar" in rejected.json()["detail"]


def test_schedule_validates_same_project_job_dependencies(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("daily-ledger"))
    value = {
        "tenant_id": "xogta",
        "child_airflow_ref": "finance-child",
        "environment_name": "production",
        "dependencies": [{"condition": "SUCCESS", "job_id": "extract-ledger"}],
    }

    missing = client.post(
        "/projects/finance/jobs/daily-ledger/schedule", headers=headers(), json=value
    )
    assert missing.status_code == 404
    assert "unknown job" in missing.json()["detail"]

    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("extract-ledger"))
    created = client.post(
        "/projects/finance/jobs/daily-ledger/schedule", headers=headers(), json=value
    )
    assert created.status_code == 201
    assert created.json()["dependencies"] == [{
        "condition": "SUCCESS",
        "job_id": "extract-ledger",
        "named_token": None,
        "group_id": None,
        "cross_project": False,
        "project_id": None,
        "exit_codes": [],
        "lookback_seconds": None,
    }]

    self_dependency = dict(value, dependencies=[{"condition": "DONE", "job_id": "daily-ledger"}])
    rejected = client.put(
        "/projects/finance/jobs/daily-ledger/schedule?expected_version=1",
        headers=headers(),
        json=self_dependency,
    )
    assert rejected.status_code == 409
    assert rejected.json()["detail"] == "schedule cannot depend on its own job"


def test_schedule_rejects_incoherent_guard_window(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("daily-ledger"))

    rejected = client.post(
        "/projects/finance/jobs/daily-ledger/schedule",
        headers=headers(),
        json={
            "tenant_id": "xogta",
            "child_airflow_ref": "finance-child",
            "environment_name": "production",
            "event_trigger": {"event_key": "ledger.ready"},
            "earliest_start": "2026-07-31T14:00:00Z",
            "latest_start": "2026-07-31T13:00:00Z",
        },
    )

    assert rejected.status_code == 409
    assert rejected.json()["detail"] == "earliest_start cannot be after latest_start"


def test_schedule_accepts_event_trigger_and_resource_guard(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post(
        "/projects/finance/jobs",
        headers=headers(),
        json=job_payload("event-ledger"),
    )

    created = client.post(
        "/projects/finance/jobs/event-ledger/schedule",
        headers=headers(),
        json={
            "tenant_id": "xogta",
            "child_airflow_ref": "finance-child",
            "environment_name": "production",
            "event_trigger": {"event_key": "finance.ledger.ready"},
            "global_resource": {"resource": "oracle-licenses", "amount": 2},
            "actions": [{
                "on": "SUCCESS",
                "action_type": "SET_SIGNAL",
                "parameters": {"signal": "finance.ledger.complete"},
            }],
            "misfire_policy": "RUN_ONCE",
        },
    )

    assert created.status_code == 201
    assert created.json()["time_trigger"] is None
    assert created.json()["event_trigger"] == {"event_key": "finance.ledger.ready"}
    assert created.json()["global_resource"] == {
        "resource": "oracle-licenses",
        "amount": 2,
    }
    assert created.json()["misfire_policy"] == "RUN_ONCE"
    assert created.json()["actions"] == [{
        "on": "SUCCESS",
        "action_type": "SET_SIGNAL",
        "parameters": {"signal": "finance.ledger.complete"},
    }]


def test_schedule_rejects_set_signal_action_without_signal_name(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("daily-ledger"))

    rejected = client.post(
        "/projects/finance/jobs/daily-ledger/schedule",
        headers=headers(),
        json={
            "tenant_id": "xogta",
            "child_airflow_ref": "finance-child",
            "environment_name": "production",
            "event_trigger": {"event_key": "ledger.ready"},
            "actions": [{"on": "SUCCESS", "action_type": "SET_SIGNAL", "parameters": {}}],
        },
    )

    assert rejected.status_code == 409
    assert rejected.json()["detail"] == "SET_SIGNAL action requires signal parameter"


def test_schedule_rejects_notify_action_without_channel(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("daily-ledger"))

    rejected = client.post(
        "/projects/finance/jobs/daily-ledger/schedule",
        headers=headers(),
        json={
            "tenant_id": "xogta",
            "child_airflow_ref": "finance-child",
            "environment_name": "production",
            "event_trigger": {"event_key": "ledger.ready"},
            "actions": [{"on": "FAILURE", "action_type": "NOTIFY", "parameters": {}}],
        },
    )

    assert rejected.status_code == 409
    assert rejected.json()["detail"] == "NOTIFY action requires channel parameter"


def test_notification_outbox_reads_are_project_scoped(postgres_dsn) -> None:
    outbox = PostgresNotificationOutbox(postgres_dsn)
    outbox.enqueue(Notification(
        "notification-1",
        "finance",
        "finance-ops",
        "daily-ledger failed",
        "Run run-1 ended with FAILED",
        datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc),
    ))
    client = TestClient(create_api(notifications=outbox))

    response = client.get("/projects/finance/notifications", headers=headers())

    assert response.status_code == 200
    assert response.json()[0]["channel"] == "finance-ops"
    assert response.json()[0]["status"] == "PENDING"
    assert response.json()[0]["attempt_count"] == 0
    assert response.json()[0]["last_error"] is None
    assert client.get(
        "/projects/finance/notifications", headers=headers("marketing")
    ).status_code == 403


def test_schedule_accepts_failure_rerun_action_without_parameters(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("daily-ledger"))

    created = client.post(
        "/projects/finance/jobs/daily-ledger/schedule",
        headers=headers(),
        json={
            "tenant_id": "xogta",
            "child_airflow_ref": "finance-child",
            "environment_name": "production",
            "event_trigger": {"event_key": "ledger.ready"},
            "actions": [{"on": "FAILURE", "action_type": "RERUN", "parameters": {}}],
        },
    )

    assert created.status_code == 201
    assert created.json()["actions"] == [
        {"on": "FAILURE", "action_type": "RERUN", "parameters": {}}
    ]


def test_schedule_validates_force_downstream_target(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("daily-ledger"))
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("publish-ledger"))
    value = {
        "tenant_id": "xogta",
        "child_airflow_ref": "finance-child",
        "environment_name": "production",
        "event_trigger": {"event_key": "ledger.ready"},
        "actions": [{
            "on": "SUCCESS",
            "action_type": "FORCE_DOWNSTREAM",
            "parameters": {"job_id": "publish-ledger"},
        }],
    }

    created = client.post(
        "/projects/finance/jobs/daily-ledger/schedule", headers=headers(), json=value
    )
    assert created.status_code == 201
    value["actions"][0]["parameters"]["job_id"] = "daily-ledger"
    rejected = client.put(
        "/projects/finance/jobs/daily-ledger/schedule?expected_version=1",
        headers=headers(),
        json=value,
    )
    assert rejected.status_code == 409
    assert "cannot target its own job" in rejected.json()["detail"]


def test_manual_run_without_execution_configuration_is_actionable(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("daily-ledger"))

    response = client.post(
        "/projects/finance/jobs/daily-ledger/runs", headers=headers()
    )

    assert response.status_code == 409
    assert response.json()["detail"] == (
        "job has no execution configuration; create its schedule with routing "
        "and any supported trigger before requesting a run"
    )


def test_manual_run_enqueues_audited_idempotent_request(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    requests = PostgresRunRequestStore(postgres_dsn)
    client = TestClient(create_api(registry, schedules, run_requests=requests))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    client.post("/projects/finance/jobs", headers=headers(), json=job_payload("daily-ledger"))
    client.post(
        "/projects/finance/jobs/daily-ledger/schedule",
        headers=headers(),
        json={
            "tenant_id": "xogta",
            "child_airflow_ref": "finance-child",
            "environment_name": "production",
            "event_trigger": {"event_key": "ledger.ready"},
        },
    )
    run_headers = {
        **headers(operator_id="operator@example.com"),
        "X-Request-ID": "manual-run-1",
    }

    first = client.post(
        "/projects/finance/jobs/daily-ledger/runs", headers=run_headers
    )
    repeated = client.post(
        "/projects/finance/jobs/daily-ledger/runs", headers=run_headers
    )

    assert first.status_code == 202
    assert repeated.status_code == 202
    assert first.json()["request_id"] == "manual-run-1"
    assert first.json()["requested_by"] == "operator@example.com"
    assert [item.request_id for item in requests.pending()] == ["manual-run-1"]
    listed = client.get("/projects/finance/run-requests", headers=headers()).json()
    assert listed[0]["request_id"] == "manual-run-1"
    assert listed[0]["status"] == "PENDING"
    assert client.get(
        "/projects/finance/run-requests", headers=headers("marketing")
    ).status_code == 403
    cancelled = client.delete(
        "/projects/finance/run-requests/manual-run-1", headers=headers()
    )
    assert cancelled.status_code == 204
    assert client.get(
        "/projects/finance/run-requests", headers=headers()
    ).json()[0]["status"] == "CANCELLED"
    assert client.delete(
        "/projects/finance/run-requests/manual-run-1", headers=headers()
    ).status_code == 409
    assert client.delete(
        "/projects/finance/run-requests/missing", headers=headers()
    ).status_code == 404


def test_manual_run_requires_scheduled_enabled_job(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    client = TestClient(create_api(registry, schedules))
    client.post("/projects/finance/environments", headers=headers(), json=payload())
    value = job_payload("daily-ledger")
    client.post("/projects/finance/jobs", headers=headers(), json=value)

    endpoint = "/projects/finance/jobs/daily-ledger/runs"
    unscheduled = client.post(endpoint, headers=headers())
    assert unscheduled.status_code == 409
    assert "no execution configuration" in unscheduled.json()["detail"]

    client.post(
        "/projects/finance/jobs/daily-ledger/schedule",
        headers=headers(),
        json={
            "tenant_id": "xogta",
            "child_airflow_ref": "finance-child",
            "environment_name": "production",
            "event_trigger": {"event_key": "ledger.ready"},
        },
    )
    value["enabled"] = False
    client.put(
        "/projects/finance/jobs/daily-ledger?expected_version=1",
        headers=headers(),
        json=value,
    )
    assert client.post(endpoint, headers=headers()).status_code == 409


def test_business_calendar_crud_is_project_scoped_and_versioned() -> None:
    client = TestClient(create_api())
    endpoint = "/projects/finance/calendars/us-business-days"
    value = {
        "calendar_id": "us-business-days",
        "time_zone": "America/New_York",
        "working_weekdays": [0, 1, 2, 3, 4],
        "holidays": ["2026-07-03"],
        "additional_business_days": ["2026-07-04"],
    }

    created = client.post("/projects/finance/calendars", headers=headers(), json=value)
    assert created.status_code == 201
    assert created.json()["version"] == 1
    assert created.json()["holidays"] == ["2026-07-03"]
    assert client.get(endpoint, headers=headers("marketing")).status_code == 403
    assert client.get(endpoint, headers=headers()).json() == created.json()

    value["holidays"].append("2026-12-25")
    updated = client.put(endpoint + "?expected_version=1", headers=headers(), json=value)
    assert updated.status_code == 200
    assert updated.json()["version"] == 2
    assert set(updated.json()["holidays"]) == {"2026-07-03", "2026-12-25"}
    assert client.put(endpoint + "?expected_version=1", headers=headers(), json=value).status_code == 409

    invalid = dict(value, working_weekdays=[7])
    rejected = client.post("/projects/finance/calendars", headers=headers(), json=invalid)
    assert rejected.status_code == 422


def test_event_ingestion_is_idempotent_and_project_scoped(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    states = PostgresSchedulerStateStore(postgres_dsn)
    client = TestClient(create_api(registry, schedules, states))
    endpoint = "/projects/finance/events/ledger.requested"
    body = {
        "occurrence_id": "ledger-2026-07-31",
        "occurred_at": "2026-07-31T13:00:00Z",
    }

    first = client.post(endpoint, headers=headers(), json=body)
    second = client.post(endpoint, headers=headers(), json=body)

    assert first.status_code == 202
    assert second.json() == first.json()
    assert states.current_state().project_events == frozenset(
        {("finance", "ledger.requested")}
    )
    listed = client.get("/projects/finance/events", headers=headers())
    assert listed.status_code == 200
    assert listed.json() == [{
        "project_id": "finance",
        "event_key": "ledger.requested",
        "occurrence_id": "ledger-2026-07-31",
        "occurred_at": "2026-07-31T13:00:00Z",
    }]
    states.consume_event("finance", "ledger.requested")
    assert client.get("/projects/finance/events", headers=headers()).json() == []
    assert client.post(endpoint, headers=headers("marketing"), json=body).status_code == 403


def test_resource_capacity_api_is_project_scoped(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    states = PostgresSchedulerStateStore(postgres_dsn)
    client = TestClient(create_api(registry, schedules, states))
    endpoint = "/projects/finance/resources/close-slots"

    configured = client.put(endpoint, headers=headers(), json={"capacity": 3})

    assert configured.status_code == 200
    assert configured.json() == {
        "project_id": "finance",
        "resource": "close-slots",
        "capacity": 3,
        "available": 3,
    }
    assert client.get(endpoint, headers=headers()).json() == configured.json()
    assert client.put(
        endpoint,
        headers=headers("marketing"),
        json={"capacity": 9},
    ).status_code == 403
    assert client.get(
        "/projects/marketing/resources/close-slots",
        headers=headers("marketing"),
    ).status_code == 404
    listed = client.get("/projects/finance/resources", headers=headers())
    assert listed.status_code == 200
    assert listed.json() == [configured.json()]
    assert client.get(
        "/projects/marketing/resources", headers=headers("marketing")
    ).json() == []


def test_mutations_require_operator_identity_and_are_audited(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    states = PostgresSchedulerStateStore(postgres_dsn)
    audits = PostgresAuditStore(postgres_dsn)
    client = TestClient(create_api(registry, schedules, states, audits))
    endpoint = "/projects/finance/environments"

    rejected = client.post(
        endpoint,
        headers=headers(operator_id=None),
        json=payload(),
    )
    created = client.post(
        endpoint,
        headers={**headers(), "X-Request-ID": "create-finance-prod"},
        json=payload(),
    )
    conflict = client.post(endpoint, headers=headers(), json={**payload(), "name": "Other"})

    assert rejected.status_code == 401
    assert created.status_code == 201
    assert created.headers["X-Request-ID"] == "create-finance-prod"
    assert conflict.status_code == 409

    records = client.get("/projects/finance/audit", headers=headers()).json()
    assert [record["status_code"] for record in records] == [409, 201, 401]
    assert records[1]["operator_id"] == "rajesh"
    assert records[1]["request_id"] == "create-finance-prod"
    assert records[2]["operator_id"] == "anonymous"
    assert all("environment_id" not in record for record in records)
    assert client.get(
        "/projects/finance/audit",
        headers=headers("marketing"),
    ).status_code == 403


def test_run_history_and_detail_are_project_scoped(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    schedules = PostgresScheduleStore(registry, postgres_dsn)
    states = PostgresSchedulerStateStore(postgres_dsn)
    audits = PostgresAuditStore(postgres_dsn)
    client = TestClient(create_api(registry, schedules, states, audits))
    at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    value = Outcome(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL,
            timestamp=at,
            source="finance-agent",
            target="master.outcome-consumer",
            project_id="finance",
            tenant_id="xogta",
        ),
        job_id="daily-ledger",
        run_id="run-2026-07-31",
        status=OutcomeStatus.SUCCESS,
        started_at=at,
        ended_at=at,
        duration_ms=1250,
        exit_code=0,
        outputs={"rows": "2400"},
        downstream_signals=["ledger.ready"],
    )
    states.record_outcome(value)

    runs = client.get("/projects/finance/runs", headers=headers())
    detail = client.get("/projects/finance/runs/run-2026-07-31", headers=headers())
    job_runs = client.get(
        "/projects/finance/jobs/daily-ledger/runs",
        headers=headers(),
    )
    filtered = client.get(
        "/projects/finance/runs?job_id=daily-ledger",
        headers=headers(),
    )
    empty_filter = client.get(
        "/projects/finance/runs?job_id=other-job",
        headers=headers(),
    )

    assert runs.status_code == 200
    assert runs.json() == [detail.json()]
    assert job_runs.json() == [detail.json()]
    assert filtered.status_code == 200
    assert filtered.json() == [detail.json()]
    assert empty_filter.status_code == 200
    assert empty_filter.json() == []
    assert detail.json()["status"] == "SUCCESS"
    assert detail.json()["outputs"] == {"rows": "2400"}
    assert client.get(
        "/projects/finance/runs/run-2026-07-31",
        headers=headers("marketing"),
    ).status_code == 403


def test_custom_run_report_is_project_scoped_and_exports_csv(postgres_dsn) -> None:
    states = PostgresSchedulerStateStore(postgres_dsn)
    reports = PostgresReportStore(postgres_dsn)
    client = TestClient(create_api(
        PostgresEnvironmentRegistry(postgres_dsn),
        states=states,
        reports=reports,
    ))
    at = datetime(2026, 7, 31, 13, 5, tzinfo=timezone.utc)
    states.record_outcome(Outcome(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=str(uuid4()),
            message_type=MessageType.OUTCOME_FINAL,
            timestamp=at,
            source="finance-agent",
            target="master.outcome-consumer",
            project_id="finance",
            tenant_id="xogta",
        ),
        job_id="daily-ledger",
        run_id="run-2026-07-31",
        status=OutcomeStatus.SUCCESS,
        started_at=at,
        ended_at=at,
        duration_ms=1250,
    ))
    definition = {
        "report_id": "ledger-runs",
        "name": "Ledger runs",
        "columns": ["job_id", "run_id", "status", "duration_ms"],
        "output_format": "CSV",
        "job_id": "daily-ledger",
        "delivery_interval_minutes": 1440,
        "destination": "s3://finance-reports/ledger-runs",
    }

    saved = client.put(
        "/projects/finance/reports/ledger-runs",
        headers=headers(),
        json=definition,
    )
    exported = client.get(
        "/projects/finance/reports/ledger-runs/export",
        headers=headers(),
    )

    assert saved.status_code == 200
    assert saved.json()["destination"] == "s3://finance-reports/ledger-runs"
    assert exported.status_code == 200
    assert exported.headers["content-type"].startswith("text/csv")
    assert exported.text == (
        "job_id,run_id,status,duration_ms\r\n"
        "daily-ledger,run-2026-07-31,SUCCESS,1250\r\n"
    )
    assert client.get(
        "/projects/finance/reports/ledger-runs/export",
        headers=headers("marketing"),
    ).status_code == 403


def test_workload_usage_api_exports_project_meter(postgres_dsn) -> None:
    meter = PostgresWorkloadMeter(postgres_dsn)
    meter.set_allowance("finance", 500)
    meter.reserve(
        "finance",
        "dispatch-1",
        datetime(2026, 8, 1, tzinfo=timezone.utc),
    )
    client = TestClient(create_api(PostgresEnvironmentRegistry(postgres_dsn), workload_meter=meter))
    endpoint = "/projects/finance/metering/workloads?period=2026-08"

    usage = client.get(endpoint, headers=headers())
    exported = client.get(endpoint + "&format=CSV", headers=headers())

    assert usage.json() == {
        "meter": "ORCHESTRATED_WORKLOADS",
        "project_id": "finance",
        "period": "2026-08",
        "workloads": 1,
        "allowance": 500,
    }
    assert exported.headers["content-type"].startswith("text/csv")
    assert "ORCHESTRATED_WORKLOADS,finance,2026-08,1,500" in exported.text
    assert client.get(endpoint, headers=headers("marketing")).status_code == 403


def test_running_execution_cancellation_queues_typed_command_from_dispatch_owner(postgres_dsn) -> None:
    repository_root = Path(__file__).parents[2]
    codec = ContractCodec(repository_root)
    states = PostgresSchedulerStateStore(postgres_dsn)
    outbox = PostgresDispatchOutbox(postgres_dsn)
    dispatch_id = str(uuid4())
    at = datetime.now(timezone.utc) - timedelta(minutes=1)
    work = WorkDispatch(
        envelope=Envelope(
            message_id=dispatch_id,
            correlation_id=str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=at,
            source="master.scheduler",
            target="finance-agent-a",
            project_id="finance",
            tenant_id="xogta",
        ),
        child_airflow_ref="finance-child",
        environment="production",
        job_id="daily-ledger",
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.DATABRICKS,
            target_environment_ref="finance-cloud",
            execution_mode=ExecutionMode.REMOTE,
            target_ref={"workspace": "finance", "job_id": "daily-ledger"},
        ),
        trigger_context=TriggerContext(
            trigger_type=TriggerType.EVENT,
            triggered_at=at,
        ),
    )
    outbox.enqueue(DispatchRecord(
        dispatch_id, "finance", "artio-orchestra.xogta.finance.work.dispatch",
        "finance", codec.encode(work), at,
    ))
    states.record_outcome(Outcome(
        envelope=Envelope(
            message_id=str(uuid4()),
            correlation_id=dispatch_id,
            message_type=MessageType.OUTCOME_PROGRESS,
            timestamp=at,
            source="finance-agent-a",
            target="master.outcome-consumer",
            project_id="finance",
            tenant_id="xogta",
        ),
        job_id="daily-ledger",
        run_id="run-1",
        status=OutcomeStatus.RUNNING,
        started_at=at,
    ))
    client = TestClient(create_api(
        states=states,
        dispatch_outbox=outbox,
        codec=codec,
    ))

    request_headers = {**headers(), "X-Request-ID": str(uuid4())}
    response = client.post(
        "/projects/finance/runs/run-1/cancel",
        headers=request_headers,
        json={"reason": "operator request"},
    )
    retry = client.post(
        "/projects/finance/runs/run-1/cancel",
        headers=request_headers,
        json={"reason": "operator request"},
    )

    assert response.status_code == 202
    assert retry.status_code == 202
    assert retry.json() == response.json()
    queued = outbox.get(response.json()["command_id"])
    command = codec.decode_cancellation(queued.value)
    assert isinstance(command, CancelExecution)
    assert command.target_message_id == dispatch_id
    assert command.target_agent_id == "finance-agent-a"
    assert command.requested_by == "rajesh"
    assert queued.topic == "artio-orchestra.xogta.finance.control"


def test_calendar_presets_list_and_seed_into_project() -> None:
    client = TestClient(create_api())

    catalogue = client.get("/calendar-presets")
    assert catalogue.status_code == 200
    ids = {item["preset_id"] for item in catalogue.json()}
    assert {"us-federal", "uk-england", "eu-target", "japan"} <= ids

    seeded = client.post(
        "/projects/finance/calendars/presets/us-federal",
        headers=headers(),
        json={"years": [2026, 2027]},
    )
    assert seeded.status_code == 201
    body = seeded.json()
    assert body["calendar_id"] == "us-federal"
    assert "2026-07-03" in body["holidays"]  # observed July 4

    # The preset lands in the project listing like any authored calendar.
    listed = client.get("/projects/finance/calendars", headers=headers())
    assert any(item["calendar_id"] == "us-federal" for item in listed.json())

    duplicate = client.post(
        "/projects/finance/calendars/presets/us-federal",
        headers=headers(),
        json={"years": [2026]},
    )
    assert duplicate.status_code == 409

    invalid_year = client.post(
        "/projects/finance/calendars/presets/us-federal",
        headers=headers(),
        json={"years": [1999]},
    )
    assert invalid_year.status_code == 422


def test_retries_is_refused_and_says_what_to_use(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    client = TestClient(create_api(registry, PostgresScheduleStore(registry, postgres_dsn)))
    client.post("/projects/finance/environments", json=payload(), headers=headers())
    refused = client.post("/projects/finance/jobs", json={**job_payload("daily-ledger"), "retries": 2}, headers=headers())
    assert refused.status_code == 422
    assert "recovery_policy.restart" in refused.json()["detail"][0]["msg"]
    created = client.post("/projects/finance/jobs", json={**job_payload("daily-ledger"), "retries": 0}, headers=headers())
    assert created.status_code == 201, created.text
    assert "retries" not in created.json()


def test_run_now_is_refused_for_a_job_that_waits_for_a_file(postgres_dsn) -> None:
    registry = PostgresEnvironmentRegistry(postgres_dsn)
    requests = PostgresRunRequestStore(postgres_dsn)
    client = TestClient(create_api(registry, PostgresScheduleStore(registry, postgres_dsn), run_requests=requests))
    client.post("/projects/finance/environments", json=payload(), headers=headers())
    client.post("/projects/finance/jobs", json=job_payload("daily-ledger"), headers=headers())
    schedule = {
        "tenant_id": "xogta", "child_airflow_ref": "finance-child", "environment_name": "production",
        "local_trigger_details": {"watch_path": "/landing/ledger", "file_pattern": "*.ctl"},
    }
    created = client.put(
        "/projects/finance/jobs/daily-ledger/schedule?expected_version=0", json=schedule, headers=headers())
    if created.status_code not in (200, 201):
        created = client.post("/projects/finance/jobs/daily-ledger/schedule", json=schedule, headers=headers())
    assert created.status_code in (200, 201), created.text
    refused = client.post("/projects/finance/jobs/daily-ledger/runs", headers=headers())
    assert refused.status_code == 409
    assert "runs when a file arrives in /landing/ledger" in refused.json()["detail"]
    assert requests.pending() == []
