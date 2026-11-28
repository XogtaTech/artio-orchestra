"""Preset business calendars for common regions, generated from rules.

Every preset is deterministic — fixed dates plus weekend-observance shifts,
nth-weekday rules, and (where needed) the computable Gregorian Easter and
equinox formulas — so the same inputs always produce the same calendar.
Lunar-calendar holidays (Chinese New Year, Diwali, Vesak) and region-specific
public holidays are deliberately excluded rather than approximated; operators
in those regions add their own dates through the normal calendar APIs.

Presets generate for an explicit year list: stored calendars are concrete
holiday sets, so extend the window before old years roll off.
"""

from calendar import monthrange
from datetime import date, timedelta
from typing import Callable, Dict, Iterable, List, Optional, Sequence, Tuple

from zoneinfo import ZoneInfo

from artio_orchestra_calendar import canada
from artio_orchestra_calendar.calendar import BusinessCalendar

MIN_YEAR = 2020
MAX_YEAR = 2100


class PresetError(ValueError):
    pass


def _observed_us(day: date) -> date:
    """US-style observance: Saturday holidays move to Friday, Sunday to Monday."""
    if day.weekday() == 5:
        return day - timedelta(days=1)
    if day.weekday() == 6:
        return day + timedelta(days=1)
    return day


def _shift_sunday(day: date) -> date:
    """Japan-style substitution: a holiday on Sunday moves to Monday."""
    if day.weekday() == 6:
        return day + timedelta(days=1)
    return day


def _nth_weekday(year: int, month: int, weekday: int, position: int) -> date:
    candidate = date(year, month, 1)
    offset = (weekday - candidate.weekday()) % 7
    return candidate + timedelta(days=offset + 7 * (position - 1))


def _last_weekday(year: int, month: int, weekday: int) -> date:
    candidate = date(year, month, monthrange(year, month)[1])
    while candidate.weekday() != weekday:
        candidate -= timedelta(days=1)
    return candidate


def _easter(year: int) -> date:
    """Anonymous Gregorian algorithm; exact for all supported years."""
    a = year % 19
    b, c = divmod(year, 100)
    d, e = divmod(b, 4)
    f = (b + 8) // 25
    g = (b - f + 1) // 3
    h = (19 * a + b - d - g + 15) % 30
    i, k = divmod(c, 4)
    l = (32 + 2 * e + 2 * i - h - k) % 7
    m = (a + 11 * h + 22 * l) // 451
    month = (h + l - 7 * m + 114) // 31
    day = ((h + l - 7 * m + 114) % 31) + 1
    return date(year, month, day)


def _japan_equinox(year: int, spring: bool) -> date:
    """Computable equinox dates, exact for 1980–2099."""
    base = 20.8431 if spring else 23.2488
    day = base + 0.242194 * (year - 1980) - (year - 1980) // 4
    return date(year, 3 if spring else 9, int(day))


def _us_federal_holidays(year: int) -> Iterable[date]:
    yield _observed_us(date(year, 1, 1))
    yield _nth_weekday(year, 1, 0, 3)  # Martin Luther King Jr. Day
    yield _nth_weekday(year, 2, 0, 3)  # Washington's Birthday
    yield _last_weekday(year, 5, 0)  # Memorial Day
    yield _observed_us(date(year, 6, 19))  # Juneteenth
    yield _observed_us(date(year, 7, 4))  # Independence Day
    yield _nth_weekday(year, 9, 0, 1)  # Labor Day
    yield _nth_weekday(year, 10, 0, 2)  # Columbus Day
    yield _observed_us(date(year, 11, 11))  # Veterans Day
    yield _nth_weekday(year, 11, 3, 4)  # Thanksgiving Day
    yield _observed_us(date(year, 12, 25))  # Christmas Day


def _uk_england_holidays(year: int) -> Iterable[date]:
    easter = _easter(year)
    new_year = date(year, 1, 1)
    yield new_year if new_year.weekday() < 5 else _observed_us(new_year)
    yield easter - timedelta(days=2)  # Good Friday
    yield easter + timedelta(days=1)  # Easter Monday
    yield _nth_weekday(year, 5, 0, 1)  # Early May bank holiday
    yield _last_weekday(year, 5, 0)  # Spring bank holiday
    yield _last_weekday(year, 8, 0)  # Summer bank holiday
    yield _observed_us(date(year, 12, 25))  # Christmas Day
    yield _observed_us(date(year, 12, 26))  # Boxing Day
    # One-off royal/commemorative holidays are year-specific proclamations
    # and are not synthesized.


def _target_holidays(year: int) -> Iterable[date]:
    easter = _easter(year)
    yield date(year, 1, 1)
    yield easter - timedelta(days=2)  # Good Friday
    yield easter + timedelta(days=1)  # Easter Monday
    yield date(year, 5, 1)  # Labour Day
    yield date(year, 12, 25)
    yield date(year, 12, 26)


def _japan_holidays(year: int) -> Iterable[date]:
    candidates = [
        _shift_sunday(date(year, 1, 1)),
        _nth_weekday(year, 1, 0, 2),  # Coming of Age Day
        _shift_sunday(date(year, 2, 11)),  # Foundation Day
        _shift_sunday(date(year, 2, 23)),  # Emperor's Birthday
        _japan_equinox(year, spring=True),
        _shift_sunday(date(year, 4, 29)),  # Showa Day
        _shift_sunday(date(year, 5, 3)),  # Constitution Memorial Day
        _shift_sunday(date(year, 5, 4)),  # Greenery Day
        _shift_sunday(date(year, 5, 5)),  # Children's Day
        _nth_weekday(year, 7, 0, 3),  # Marine Day
        _shift_sunday(date(year, 8, 11)),  # Mountain Day
        _nth_weekday(year, 10, 0, 2),  # Sports Day
        _japan_equinox(year, spring=False),
        _shift_sunday(date(year, 11, 3)),  # Culture Day
        _shift_sunday(date(year, 11, 23)),  # Labour Thanksgiving Day
    ]
    # Substitute holidays must not collide with each other: when a shifted
    # date lands on an already-taken day, advance to the next free weekday.
    resolved: List[date] = []
    taken = set(resolved)
    for candidate in sorted(candidates):
        while candidate.weekday() == 6 or candidate in taken:
            candidate += timedelta(days=1)
        taken.add(candidate)
        resolved.append(candidate)
    return resolved


_PRESETS: Dict[str, Dict[str, object]] = {
    "ca-federal": {
        "description": "Canadian federal holidays (nationwide public service)",
        "time_zone": "America/Toronto",
        "engine": canada.canada_federal,
    },
    "ca-on": {
        "description": "Ontario statutory holidays",
        "time_zone": "America/Toronto",
        "engine": canada.ontario,
    },
    "ca-qc": {
        "description": "Québec statutory holidays (Journée nationale des patriotes, Fête nationale)",
        "time_zone": "America/Montreal",
        "engine": canada.quebec,
    },
    "ca-bc": {
        "description": "British Columbia statutory holidays",
        "time_zone": "America/Vancouver",
        "engine": canada.british_columbia,
    },
    "ca-ab": {
        "description": "Alberta statutory holidays",
        "time_zone": "America/Edmonton",
        "engine": canada.alberta,
    },
    "ca-sk": {
        "description": "Saskatchewan statutory holidays",
        "time_zone": "America/Regina",
        "engine": canada.saskatchewan,
    },
    "ca-mb": {
        "description": "Manitoba statutory holidays (Louis Riel Day)",
        "time_zone": "America/Winnipeg",
        "engine": canada.manitoba,
    },
    "ca-ns": {
        "description": "Nova Scotia statutory holidays (Heritage Day)",
        "time_zone": "America/Halifax",
        "engine": canada.nova_scotia,
    },
    "ca-nb": {
        "description": "New Brunswick statutory holidays",
        "time_zone": "America/Moncton",
        "engine": canada.new_brunswick,
    },
    "ca-pe": {
        "description": "Prince Edward Island statutory holidays (Islander Day)",
        "time_zone": "America/Halifax",
        "engine": canada.prince_edward_island,
    },
    "ca-nl": {
        "description": "Newfoundland and Labrador statutory holidays",
        "time_zone": "America/St_Johns",
        "engine": canada.newfoundland_and_labrador,
    },
    "ca-yt": {
        "description": "Yukon statutory holidays (Heritage Day, Discovery Day)",
        "time_zone": "America/Whitehorse",
        "engine": canada.yukon,
    },
    "ca-nt": {
        "description": "Northwest Territories statutory holidays",
        "time_zone": "America/Yellowknife",
        "engine": canada.northwest_territories,
    },
    "ca-nu": {
        "description": "Nunavut statutory holidays (Nunavut Day)",
        "time_zone": "America/Iqaluit",
        "engine": canada.nunavut,
    },
    "us-federal": {
        "description": "United States federal holidays (weekend observance shifts)",
        "time_zone": "America/New_York",
        "engine": _us_federal_holidays,
    },
    "uk-england": {
        "description": "England & Wales banking holidays (rule-based; one-off proclamations excluded)",
        "time_zone": "Europe/London",
        "engine": _uk_england_holidays,
    },
    "eu-target": {
        "description": "TARGET closing calendar for euro-area payments",
        "time_zone": "Europe/Berlin",
        "engine": _target_holidays,
    },
    "japan": {
        "description": "Japanese public holidays (computed equinoxes, valid through 2099)",
        "time_zone": "Asia/Tokyo",
        "engine": _japan_holidays,
    },
}


def preset_ids() -> Tuple[str, ...]:
    return tuple(sorted(_PRESETS))


def describe_preset(preset_id: str) -> Dict[str, str]:
    try:
        preset = _PRESETS[preset_id]
    except KeyError as error:
        raise PresetError("unknown calendar preset: {}".format(preset_id)) from error
    return {
        "preset_id": preset_id,
        "description": str(preset["description"]),
        "time_zone": str(preset["time_zone"]),
    }


def preset_summaries() -> List[Dict[str, str]]:
    return [describe_preset(preset_id) for preset_id in preset_ids()]


def preset_calendar(
    preset_id: str,
    years: Sequence[int],
    calendar_id: Optional[str] = None,
) -> BusinessCalendar:
    """Build a concrete calendar from a preset for the requested years."""
    try:
        preset = _PRESETS[preset_id]
    except KeyError as error:
        raise PresetError("unknown calendar preset: {}".format(preset_id)) from error
    if not years:
        raise PresetError("at least one year is required")
    engine: Callable[[int], Iterable[date]] = preset["engine"]
    ZoneInfo(str(preset["time_zone"]))
    holidays: set = set()
    for year in sorted(set(years)):
        if not MIN_YEAR <= year <= MAX_YEAR:
            raise PresetError(
                "preset year {} is outside the supported {}-{} range".format(
                    year, MIN_YEAR, MAX_YEAR
                )
            )
        holidays.update(engine(year))
    return BusinessCalendar(
        calendar_id=calendar_id or preset_id,
        time_zone=str(preset["time_zone"]),
        working_weekdays=frozenset({0, 1, 2, 3, 4}),
        holidays=frozenset(holidays),
    )
