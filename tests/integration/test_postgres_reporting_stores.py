"""Run trends, reports, workload metering and the evidence archive ledger
against real PostgreSQL.

Each test writes through one store instance and reads through a second, so
what is checked is the database, not a connection's own view.
"""

import json
import os
from datetime import date, datetime, timezone
from uuid import uuid4

import psycopg
import pytest

from artio_orchestra_core import Envelope, MessageType, Outcome, OutcomeStatus
from artio_orchestra_master.evidence_archive import (
    ArchiveSegment,
    ChainHeadAnchor,
    PostgresEvidenceArchiveLedger,
    ProjectAnchorBlockExporter,
    verify_project_anchor_blocks,
)
from artio_orchestra_master.metering import PostgresWorkloadMeter, WorkloadAllowanceExceeded
from artio_orchestra_master.postgres_migrations import migrate_postgres
from artio_orchestra_master.reporting import PostgresReportStore, ReportDefinition
from artio_orchestra_master.run_trends import PostgresRunTrendStore


DSN = os.environ.get("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARTIO_ORCHESTRA_TEST_POSTGRES_DSN is not configured")

AT = datetime(2026, 8, 2, 13, 5, tzinfo=timezone.utc)
RUN_A = "01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f"
RUN_B = "01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e60"


@pytest.fixture(autouse=True)
def clean_tables() -> None:
    migrate_postgres(DSN)
    with psycopg.connect(DSN) as connection:
        connection.execute(
            "TRUNCATE run_trend_events, report_definitions, workload_allowances, "
            "metered_workloads, evidence_archive_segments, chain_head_anchors, project_anchor_blocks"
        )


def outcome(correlation_id: str, duration_ms: int, metrics=None) -> Outcome:
    return Outcome(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=correlation_id,
            message_type=MessageType.OUTCOME_FINAL, timestamp=AT, source="agent",
            target="master", project_id="finance", tenant_id="xogta",
        ),
        job_id="daily-ledger", run_id="native-" + correlation_id,
        status=OutcomeStatus.SUCCESS, started_at=AT, ended_at=AT,
        duration_ms=duration_ms, exit_code=0, metrics=metrics or {},
    )


def test_run_trends_are_idempotent_and_averaged_as_floats() -> None:
    writer = PostgresRunTrendStore(DSN)
    try:
        assert writer.record_outcome(outcome(RUN_A, 1000, {
            "input_volume": 250000.5,
            "upstream_completion_ms": 90000,
        }))
        assert writer.record_outcome(outcome(RUN_A, 1000)) is False
        assert writer.record_outcome(outcome(RUN_B, 2001))
    finally:
        writer.close()

    reader = PostgresRunTrendStore(DSN)
    try:
        trends = reader.daily("finance", date(2026, 8, 1), date(2026, 8, 3))
        assert [(item.day, item.status, item.run_count) for item in trends] == [
            (date(2026, 8, 2), "SUCCESS", 2)
        ]
        # PostgreSQL averages integers to NUMERIC; the store hands back a float.
        assert isinstance(trends[0].average_duration_ms, float)
        assert trends[0].average_duration_ms == 1500.5

        observations = reader.sla_observations("finance", "daily-ledger")
        assert len(observations) == 1
        assert observations[0].input_volume == 250000.5
        assert observations[0].ended_at == AT
    finally:
        reader.close()


def test_report_definitions_round_trip_and_track_delivery() -> None:
    writer = PostgresReportStore(DSN)
    report = ReportDefinition(
        report_id="daily-failures",
        project_id="finance",
        name="Daily failures",
        columns=("job_id", "run_id", "status"),
        output_format="CSV",
        status="FAILED",
        delivery_interval_minutes=60,
        destination="s3://finance-reports/daily-failures",
    )
    try:
        writer.put(report)
        writer.put(report)
        assert [item.report_id for item in writer.due(AT)] == ["daily-failures"]
        writer.mark_delivered(report, AT)
    finally:
        writer.close()

    reader = PostgresReportStore(DSN)
    try:
        saved = reader.get("finance", "daily-failures")
        assert saved.columns == ("job_id", "run_id", "status")
        assert saved.last_delivered_at == AT
        assert reader.list_for_project("marketing") == []
        assert reader.due(AT) == []
    finally:
        reader.close()


def test_workload_meter_enforces_allowance_across_connections() -> None:
    first = PostgresWorkloadMeter(DSN)
    second = PostgresWorkloadMeter(DSN)
    try:
        first.set_allowance("finance", 2)
        assert first.reserve("finance", "dispatch-1", AT) is True
        assert second.reserve("finance", "dispatch-1", AT) is False
        assert second.reserve("finance", "dispatch-2", AT) is True
        with pytest.raises(WorkloadAllowanceExceeded, match="exhausted 2"):
            first.reserve("finance", "dispatch-3", AT)

        usage = second.usage("finance", "2026-08")
        assert (usage.workloads, usage.allowance) == (2, 2)
        exported = json.loads(first.export("2026-08"))
        assert exported == [{
            "meter": "ORCHESTRATED_WORKLOADS",
            "project_id": "finance",
            "period": "2026-08",
            "workloads": 2,
            "allowance": 2,
        }]
    finally:
        first.close()
        second.close()


def test_evidence_archive_ledger_round_trips_and_continues_anchor_chain() -> None:
    class WormSink:
        writes = []

        def put_if_absent(self, uri, payload, **options):
            self.writes.append((uri, payload, options))

    sink = WormSink()
    first = PostgresEvidenceArchiveLedger(DSN)
    try:
        planned = ArchiveSegment(
            project_id="finance", sequence=1, after=(0, 0), last=(7, 3), record_count=2,
            previous_sha256="0" * 64, state="pending", sha256=None, uri=None,
            planned_at=AT, written_at=None,
        )
        first.plan_segment(planned)
        first.mark_written("finance", 1, "a" * 64, "worm://evidence/finance/1", AT)
        with pytest.raises(RuntimeError, match="not pending"):
            first.mark_written("finance", 1, "f" * 64, "worm://evidence/finance/other", AT)
        anchor = ChainHeadAnchor(
            project_id="finance", stream_id="ledger", chain_value="b" * 64,
            uri="worm://chain-heads/finance/ledger", sha256="c" * 64, anchored_at=AT,
        )
        first.record_anchor(anchor)
        first.record_anchor(anchor)
        block = ProjectAnchorBlockExporter(
            first, sink, "worm://project-anchors"
        ).export("finance", {"ledger": "d" * 64}, AT)
    finally:
        first.close()

    reopened = PostgresEvidenceArchiveLedger(DSN)
    try:
        assert list(reopened.segments("finance")) == [ArchiveSegment(
            project_id="finance", sequence=1, after=(0, 0), last=(7, 3), record_count=2,
            previous_sha256="0" * 64, state="written", sha256="a" * 64,
            uri="worm://evidence/finance/1", planned_at=AT, written_at=AT,
        )]
        assert reopened.get_anchor("finance", "ledger", "b" * 64) == anchor
        assert reopened.latest_project_anchor("finance") == block
        second = ProjectAnchorBlockExporter(
            reopened, sink, "worm://project-anchors"
        ).export("finance", {"ledger": "e" * 64}, AT)
    finally:
        reopened.close()

    assert second.sequence == 2
    assert second.previous_anchor == block.block_hash
    verify_project_anchor_blocks([json.loads(payload) for _, payload, _ in sink.writes])
