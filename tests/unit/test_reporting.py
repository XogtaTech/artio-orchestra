from datetime import datetime, timezone

from artio_orchestra_master.reporting import (
    ReportDefinition,
    ReportDeliveryService,
    PostgresReportStore,
    render_report,
)
from artio_orchestra_master.state_store import RunRecord


def run(run_id="run-1", status="SUCCEEDED"):
    at = datetime(2026, 8, 1, 12, 0, tzinfo=timezone.utc)
    return RunRecord(
        project_id="finance",
        job_id="daily-ledger",
        run_id=run_id,
        correlation_id="correlation-1",
        status=status,
        started_at=at,
        ended_at=at,
        duration_ms=1000,
        exit_code=0,
        error=None,
        metrics={},
        outputs={},
        artifact_refs=[],
        produced_datasets=[],
        downstream_signals=[],
        updated_at=at,
    )


def report(output_format="JSON", **values):
    return ReportDefinition(
        report_id="daily-failures",
        project_id="finance",
        name="Daily failures",
        columns=("job_id", "run_id", "status", "duration_ms"),
        output_format=output_format,
        **values
    )


def test_report_definitions_persist_and_remain_project_scoped(postgres_dsn) -> None:
    store = PostgresReportStore(postgres_dsn)
    store.put(report(status="FAILED"))

    saved = store.get("finance", "daily-failures")

    assert saved.status == "FAILED"
    assert store.list_for_project("finance") == [saved]
    assert store.list_for_project("marketing") == []


def test_json_and_csv_exports_use_selected_columns() -> None:
    value = run()

    assert render_report(report(), [value]) == (
        '[{"duration_ms":1000,"job_id":"daily-ledger",'
        '"run_id":"run-1","status":"SUCCEEDED"}]'
    )
    assert render_report(report("CSV"), [value]) == (
        "job_id,run_id,status,duration_ms\r\n"
        "daily-ledger,run-1,SUCCEEDED,1000\r\n"
    )


def test_scheduled_delivery_is_idempotent_until_next_interval(postgres_dsn) -> None:
    store = PostgresReportStore(postgres_dsn)
    scheduled = report(
        delivery_interval_minutes=60,
        destination="s3://finance-reports/daily-failures",
    )
    store.put(scheduled)
    sent = []

    class Runs:
        def list_runs(self, project_id, limit, job_id=None):
            return [run()]

    service = ReportDeliveryService(
        store,
        Runs(),
        lambda destination, output_format, payload: sent.append(
            (destination, output_format, payload)
        ),
    )
    at = datetime(2026, 8, 1, 12, 0, tzinfo=timezone.utc)

    assert service.deliver_due(at) == 1
    assert service.deliver_due(at) == 0
    assert len(sent) == 1
