from datetime import date

import pytest

from artio_orchestra_calendar import BusinessCalendar
from artio_orchestra_master.calendar_store import PostgresCalendarStore


def calendar(calendar_id: str = "us-business-days") -> BusinessCalendar:
    return BusinessCalendar(
        calendar_id=calendar_id,
        time_zone="America/New_York",
        holidays=frozenset({date(2026, 7, 3)}),
        additional_business_days=frozenset({date(2026, 7, 4)}),
    )


def test_calendar_store_persists_project_owned_rules_and_versions(postgres_dsn) -> None:
    store = PostgresCalendarStore(postgres_dsn)
    created = store.create("finance", calendar())

    assert created.version == 1
    assert store.get("finance", created.calendar_id) == created
    assert store.list_for_project("marketing") == []
    with pytest.raises(KeyError):
        store.get("marketing", created.calendar_id)

    updated = store.update(
        "finance",
        BusinessCalendar(
            calendar_id=created.calendar_id,
            time_zone=created.time_zone,
            holidays=created.holidays | {date(2026, 12, 25)},
        ),
        expected_version=1,
    )
    assert updated.version == 2
    assert date(2026, 12, 25) in updated.holidays
    with pytest.raises(ValueError, match="version conflict"):
        store.update("finance", calendar(), expected_version=1)

    store.close()
    reopened = PostgresCalendarStore(postgres_dsn)
    assert reopened.get("finance", created.calendar_id) == updated


def test_calendar_ids_are_globally_unique_for_scheduler_resolution(postgres_dsn) -> None:
    store = PostgresCalendarStore(postgres_dsn)
    store.create("finance", calendar())

    with pytest.raises(ValueError, match="already exists"):
        store.create("marketing", calendar())