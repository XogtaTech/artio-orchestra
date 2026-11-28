from datetime import datetime, timedelta, timezone

import pytest

from artio_orchestra_master.run_trends import SlaObservation
from artio_orchestra_master.sla_prediction import QuantileSlaPredictor


START = datetime(2026, 7, 1, tzinfo=timezone.utc)


def observations(count=40):
    values = []
    for index in range(count):
        volume = 100000 + index * 25000
        upstream_ms = 30000 + (index % 8) * 15000
        duration_seconds = 240 + volume / 2500 + upstream_ms / 1000 * 0.7
        if index % 10 == 0:
            duration_seconds += 90
        values.append(SlaObservation(
            ended_at=START + timedelta(days=index, seconds=duration_seconds),
            duration_ms=int(duration_seconds * 1000),
            input_volume=volume,
            upstream_completion_ms=upstream_ms,
        ))
    return values


def test_prediction_returns_p50_p90_completion_and_uses_workload_features() -> None:
    predictor = QuantileSlaPredictor(minimum_runs=10, iterations=3500)
    history = observations()

    normal = predictor.predict(history, START, 300000, 45000)
    heavy = predictor.predict(history, START, 900000, 120000)

    assert normal.p90_complete_at >= normal.p50_complete_at
    assert heavy.p50_duration_seconds > normal.p50_duration_seconds
    assert heavy.p90_duration_seconds > normal.p90_duration_seconds
    assert normal.training_runs == 40


def test_rolling_backtest_reports_interval_coverage() -> None:
    report = QuantileSlaPredictor(minimum_runs=10, iterations=1200).backtest(
        observations(24)
    )

    assert report.predictions == 14
    assert 0.70 <= report.p90_coverage <= 1.0


def test_prediction_refuses_sparse_or_invalid_features() -> None:
    predictor = QuantileSlaPredictor(minimum_runs=10)

    with pytest.raises(ValueError, match="at least 10"):
        predictor.predict(observations(9), START, 1000, 1000)
    with pytest.raises(ValueError, match="cannot be negative"):
        predictor.predict(observations(), START, -1, 1000)