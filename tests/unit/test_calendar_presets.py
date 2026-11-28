"""Preset business calendars: known-date correctness and API seeding."""

from datetime import date

import pytest

from artio_orchestra_calendar.presets import (
    PresetError,
    describe_preset,
    preset_calendar,
    preset_ids,
    preset_summaries,
)


def test_preset_catalogue_is_stable_and_described() -> None:
    assert preset_ids() == (
        "ca-ab",
        "ca-bc",
        "ca-federal",
        "ca-mb",
        "ca-nb",
        "ca-nl",
        "ca-ns",
        "ca-nt",
        "ca-nu",
        "ca-on",
        "ca-pe",
        "ca-qc",
        "ca-sk",
        "ca-yt",
        "eu-target",
        "japan",
        "uk-england",
        "us-federal",
    )
    for summary in preset_summaries():
        assert summary["description"]
        assert summary["time_zone"]


def test_us_federal_2026_matches_official_dates_with_observance_shifts() -> None:
    calendar = preset_calendar("us-federal", [2026])

    # July 4 2026 falls on a Saturday: observed Friday, raw date excluded.
    assert date(2026, 7, 3) in calendar.holidays
    assert date(2026, 7, 4) not in calendar.holidays
    assert date(2026, 1, 19) in calendar.holidays  # MLK, 3rd Monday
    assert date(2026, 5, 25) in calendar.holidays  # Memorial, last Monday
    assert date(2026, 11, 26) in calendar.holidays  # Thanksgiving, 4th Thursday
    assert calendar.is_business_day(date(2026, 7, 3)) is False
    assert calendar.next_business_day(date(2026, 7, 3)) == date(2026, 7, 6)


def test_uk_and_target_calendars_compute_easter_dependent_holidays() -> None:
    uk = preset_calendar("uk-england", [2026])
    # Easter Sunday 2026-04-05: Good Friday and Easter Monday flank it.
    assert date(2026, 4, 3) in uk.holidays
    assert date(2026, 4, 6) in uk.holidays
    assert uk.is_business_day(date(2026, 4, 5)) is False  # Sunday anyway

    target = preset_calendar("eu-target", [2026])
    assert target.is_business_day(date(2026, 12, 25)) is False
    assert target.is_business_day(date(2026, 12, 31)) is True


def test_japan_2026_matches_official_calendar_including_substitutes() -> None:
    japan = preset_calendar("japan", [2026])

    assert date(2026, 4, 29) in japan.holidays  # Showa Day
    assert date(2026, 7, 20) in japan.holidays  # Marine Day, 3rd Monday
    assert date(2026, 11, 3) in japan.holidays  # Culture Day
    # May 3 2026 is a Sunday; the substitution cascade produces May 4-6.
    assert {date(2026, 5, 4), date(2026, 5, 5), date(2026, 5, 6)} <= japan.holidays
    assert len(japan.holidays) == len(set(japan.holidays))
    assert all(day.weekday() != 6 for day in japan.holidays)


def test_presets_are_deterministic_across_registrations() -> None:
    first = preset_calendar("us-federal", [2026, 2027])
    second = preset_calendar("us-federal", [2027, 2026])
    assert first == second


def test_preset_validation_fails_closed() -> None:
    with pytest.raises(PresetError, match="unknown calendar preset"):
        preset_calendar("antarctic", [2026])
    with pytest.raises(PresetError, match="at least one year"):
        preset_calendar("us-federal", [])
    with pytest.raises(PresetError, match="outside the supported"):
        preset_calendar("us-federal", [2019])
    with pytest.raises(PresetError, match="unknown calendar preset"):
        describe_preset("nope")


def test_canadian_federal_2026_with_collision_aware_observance() -> None:
    calendar = preset_calendar("ca-federal", [2026])

    assert date(2026, 5, 18) in calendar.holidays  # Victoria Day, before May 25
    assert date(2026, 5, 25) not in calendar.holidays
    assert date(2026, 9, 30) in calendar.holidays  # Truth and Reconciliation
    assert date(2026, 10, 12) in calendar.holidays  # Thanksgiving, 2nd Monday
    assert date(2026, 12, 25) in calendar.holidays
    # Christmas 2026 is a Friday and Boxing Day a Saturday: Boxing Day shifts
    # past the weekend to Monday the 28th without colliding with Christmas.
    assert date(2026, 12, 28) in calendar.holidays


def test_provincial_calendars_differ_correctly() -> None:
    on = preset_calendar("ca-on", [2026])
    qc = preset_calendar("ca-qc", [2026])
    bc = preset_calendar("ca-bc", [2026])
    nu = preset_calendar("ca-nu", [2026])
    yt = preset_calendar("ca-yt", [2026])

    assert date(2026, 6, 24) in qc.holidays  # Fête nationale
    assert date(2026, 6, 24) not in on.holidays
    assert date(2026, 9, 30) not in on.holidays  # optional in Ontario
    assert date(2026, 9, 30) in bc.holidays      # statutory in BC
    assert date(2026, 8, 3) in bc.holidays       # BC Day
    assert date(2026, 7, 9) in nu.holidays       # Nunavut Day
    assert date(2026, 2, 20) in yt.holidays      # Heritage Day, 3rd Friday Feb
    assert date(2026, 8, 17) in yt.holidays      # Discovery Day, 3rd Monday Aug
    assert date(2026, 6, 22) in yt.holidays      # June 21 Sunday -> observed

    for calendar in (on, qc, bc, nu, yt):
        # Observance shifting never leaves weekends inside the holiday set.
        assert all(day.weekday() < 5 for day in calendar.holidays)
