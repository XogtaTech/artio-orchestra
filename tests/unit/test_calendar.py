from datetime import date

import pytest

from artio_orchestra_calendar import BusinessCalendar, CalendarRegistry


def calendar() -> BusinessCalendar:
    return BusinessCalendar(
        calendar_id="us-business-days",
        time_zone="America/New_York",
        holidays=frozenset({date(2026, 7, 3)}),
        additional_business_days=frozenset({date(2026, 7, 4)}),
    )


def test_business_day_rules_and_explicit_overrides() -> None:
    result = calendar()

    assert result.is_business_day(date(2026, 7, 2))
    assert not result.is_business_day(date(2026, 7, 3))
    assert result.is_business_day(date(2026, 7, 4))
    assert not result.is_business_day(date(2026, 7, 5))


def test_nth_and_next_business_day_resolution() -> None:
    result = calendar()

    assert result.nth_business_day(2026, 7, 1) == date(2026, 7, 1)
    assert result.nth_business_day(2026, 7, 4) == date(2026, 7, 6)
    assert result.nth_business_day(2026, 7, -1) == date(2026, 7, 31)
    assert result.next_business_day(date(2026, 7, 2)) == date(2026, 7, 4)

    with pytest.raises(ValueError, match="cannot be zero"):
        result.nth_business_day(2026, 7, 0)


def test_registry_combines_named_calendar_constraints() -> None:
    registry = CalendarRegistry((calendar(),))

    assert registry.evaluate(
        date(2026, 7, 31),
        business_calendar_id="us-business-days",
        nth_business_day=-1,
    )
    assert not registry.evaluate(
        date(2026, 7, 30),
        business_calendar_id="us-business-days",
        nth_business_day=-1,
    )
