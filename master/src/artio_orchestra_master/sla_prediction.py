import math
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Sequence

from artio_orchestra_master.run_trends import SlaObservation


@dataclass(frozen=True)
class SlaPrediction:
    p50_complete_at: datetime
    p90_complete_at: datetime
    p50_duration_seconds: float
    p90_duration_seconds: float
    training_runs: int


@dataclass(frozen=True)
class SlaBacktest:
    predictions: int
    p90_coverage: float


class QuantileSlaPredictor:
    def __init__(self, minimum_runs: int = 10, iterations: int = 3000) -> None:
        if minimum_runs < 3 or iterations < 100:
            raise ValueError("SLA predictor limits are too small")
        self._minimum_runs = minimum_runs
        self._iterations = iterations

    def predict(
        self,
        observations: Sequence[SlaObservation],
        started_at: datetime,
        input_volume: float,
        upstream_completion_ms: float,
    ) -> SlaPrediction:
        if started_at.tzinfo is None:
            raise ValueError("prediction start must be timezone-aware")
        if input_volume < 0 or upstream_completion_ms < 0:
            raise ValueError("prediction features cannot be negative")
        if len(observations) < self._minimum_runs:
            raise ValueError(
                "SLA prediction requires at least {} complete runs".format(self._minimum_runs)
            )
        p50 = self._fit_predict(observations, input_volume, upstream_completion_ms, 0.50)
        p90 = max(p50, self._fit_predict(observations, input_volume, upstream_completion_ms, 0.90))
        start = started_at.astimezone(timezone.utc)
        return SlaPrediction(
            p50_complete_at=start + timedelta(seconds=p50),
            p90_complete_at=start + timedelta(seconds=p90),
            p50_duration_seconds=p50,
            p90_duration_seconds=p90,
            training_runs=len(observations),
        )

    def backtest(self, observations: Sequence[SlaObservation]) -> SlaBacktest:
        covered = 0
        predictions = 0
        for index in range(self._minimum_runs, len(observations)):
            actual = observations[index]
            forecast = self.predict(
                observations[:index],
                actual.ended_at - timedelta(milliseconds=actual.duration_ms),
                actual.input_volume,
                actual.upstream_completion_ms,
            )
            covered += actual.duration_ms / 1000.0 <= forecast.p90_duration_seconds
            predictions += 1
        return SlaBacktest(
            predictions=predictions,
            p90_coverage=covered / predictions if predictions else 0.0,
        )

    def _fit_predict(
        self,
        observations: Sequence[SlaObservation],
        input_volume: float,
        upstream_completion_ms: float,
        quantile: float,
    ) -> float:
        raw = [
            (item.input_volume, item.upstream_completion_ms / 1000.0)
            for item in observations
        ]
        means = tuple(sum(row[column] for row in raw) / len(raw) for column in range(2))
        scales = tuple(
            max(1.0, math.sqrt(sum((row[column] - means[column]) ** 2 for row in raw) / len(raw)))
            for column in range(2)
        )
        features = [
            (1.0, (row[0] - means[0]) / scales[0], (row[1] - means[1]) / scales[1])
            for row in raw
        ]
        targets = [item.duration_ms / 1000.0 / 3600.0 for item in observations]
        ordered = sorted(targets)
        intercept = ordered[max(0, math.ceil(quantile * len(ordered)) - 1)]
        coefficients = [intercept, 0.0, 0.0]
        learning_rate = 0.03
        for iteration in range(self._iterations):
            gradient = [0.0, 0.0, 0.0]
            for row, target in zip(features, targets, strict=True):
                residual = target - sum(value * weight for value, weight in zip(row, coefficients, strict=True))
                derivative = -quantile if residual >= 0 else 1.0 - quantile
                for column, value in enumerate(row):
                    gradient[column] += derivative * value
            step = learning_rate / math.sqrt(iteration + 1)
            for column in range(3):
                coefficients[column] -= step * gradient[column] / len(features)
        requested = (
            1.0,
            (input_volume - means[0]) / scales[0],
            (upstream_completion_ms / 1000.0 - means[1]) / scales[1],
        )
        residuals = sorted(
            target - sum(value * weight for value, weight in zip(row, coefficients, strict=True))
            for row, target in zip(features, targets, strict=True)
        )
        calibration = residuals[max(0, math.ceil(quantile * len(residuals)) - 1)]
        estimate = sum(
            value * weight for value, weight in zip(requested, coefficients, strict=True)
        ) + calibration
        return max(0.0, estimate * 3600.0)