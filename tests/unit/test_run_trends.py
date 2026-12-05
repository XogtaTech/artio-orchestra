from datetime import date, datetime, timezone
from uuid import uuid4

from artio_orchestra_core import Envelope, MessageType, Outcome, OutcomeStatus
from artio_orchestra_master.run_trends import PostgresRunTrendStore


def outcome(
    correlation_id="01924f1e-6d7b-7c3a-9f21-6b1f2c3d4e5f",
    message_type=MessageType.OUTCOME_FINAL,
    metrics=None,
):
    at = datetime(2026, 8, 2, 13, 5, tzinfo=timezone.utc)
    return Outcome(
        envelope=Envelope(
            message_id=str(uuid4()), correlation_id=correlation_id,
            message_type=message_type, timestamp=at, source="agent", target="master",
            project_id="finance", tenant_id="xogta",
        ),
        job_id="daily-ledger", run_id="native-run-1", status=OutcomeStatus.SUCCESS,
        started_at=at, ended_at=at, duration_ms=1250, exit_code=0,
        metrics=metrics or {},
    )


def test_terminal_run_trends_are_idempotent_and_queryable(postgres_dsn) -> None:
    store = PostgresRunTrendStore(postgres_dsn)
    value = outcome()

    assert store.record_outcome(value)
    assert store.record_outcome(value) is False
    assert store.record_outcome(outcome(message_type=MessageType.OUTCOME_PROGRESS)) is False

    trends = store.daily("finance", date(2026, 8, 1), date(2026, 8, 3))
    assert [(item.status, item.run_count, item.average_duration_ms) for item in trends] == [
        ("SUCCESS", 1, 1250.0)
    ]
    store.close()


def test_trend_store_survives_independently_of_operational_state(postgres_dsn) -> None:
    first = PostgresRunTrendStore(postgres_dsn)
    first.record_outcome(outcome())
    first.close()

    reopened = PostgresRunTrendStore(postgres_dsn)
    assert reopened.daily("finance", date(2026, 8, 2), date(2026, 8, 2))[0].run_count == 1
    reopened.close()


def test_sla_observations_require_both_non_clock_features(postgres_dsn) -> None:
    store = PostgresRunTrendStore(postgres_dsn)
    store.record_outcome(outcome(metrics={
        "input_volume": 250000,
        "upstream_completion_ms": 90000,
    }))

    observations = store.sla_observations("finance", "daily-ledger")

    assert len(observations) == 1
    assert observations[0].input_volume == 250000
    assert observations[0].upstream_completion_ms == 90000
    store.close()