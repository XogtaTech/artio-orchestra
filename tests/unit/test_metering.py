from datetime import datetime, timezone

import pytest

from artio_orchestra_master.metering import (
    METER_NAME,
    PostgresWorkloadMeter,
    WorkloadAllowanceExceeded,
)


def test_workload_is_counted_once_per_dispatch(postgres_dsn) -> None:
    meter = PostgresWorkloadMeter(postgres_dsn)
    at = datetime(2026, 8, 1, tzinfo=timezone.utc)

    assert meter.reserve("finance", "dispatch-1", at) is True
    assert meter.reserve("finance", "dispatch-1", at) is False

    assert meter.usage("finance", "2026-08").workloads == 1


def test_monthly_allowance_is_enforced_before_reservation(postgres_dsn) -> None:
    meter = PostgresWorkloadMeter(postgres_dsn)
    meter.set_allowance("finance", 1)
    at = datetime(2026, 8, 1, tzinfo=timezone.utc)
    meter.reserve("finance", "dispatch-1", at)

    with pytest.raises(WorkloadAllowanceExceeded, match="exhausted 1"):
        meter.reserve("finance", "dispatch-2", at)

    assert meter.usage("finance", "2026-08").workloads == 1


def test_allowance_resets_by_utc_billing_month(postgres_dsn) -> None:
    meter = PostgresWorkloadMeter(postgres_dsn)
    meter.set_allowance("finance", 1)

    meter.reserve("finance", "dispatch-july", datetime(2026, 7, 31, 23, tzinfo=timezone.utc))
    meter.reserve("finance", "dispatch-august", datetime(2026, 8, 1, tzinfo=timezone.utc))

    assert meter.usage("finance", "2026-07").workloads == 1
    assert meter.usage("finance", "2026-08").workloads == 1


def test_usage_exports_named_commercial_meter(postgres_dsn) -> None:
    meter = PostgresWorkloadMeter(postgres_dsn)
    meter.set_allowance("finance", 500)
    meter.reserve("finance", "dispatch-1", datetime(2026, 8, 1, tzinfo=timezone.utc))

    exported = meter.export("2026-08")

    assert METER_NAME in exported
    assert '"workloads":1' in exported
    assert '"allowance":500' in exported
