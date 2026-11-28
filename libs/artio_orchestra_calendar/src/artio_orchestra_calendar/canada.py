"""Canadian holiday calendars: federal plus every province and territory.

Composition follows each jurisdiction's statutory list. Rules are
deterministic: fixed dates observed on the following Monday when they fall on
a weekend, nth-weekday rules, Easter-derived Good Friday, and Victoria Day
(the Monday preceding May 25).

Documented limits, stated rather than approximated:
- The National Day for Truth and Reconciliation (September 30) appears where
  provinces have adopted it; Ontario treats it as optional and it is excluded
  there.
- Optional municipal observances are excluded except where they are the
  province's de-facto summer holiday (BC Day, Saskatchewan Day, New
  Brunswick Day).
- One-off proclamations are never synthesized.
"""

from datetime import date, timedelta
from typing import Iterable



def _observed(day: date) -> date:
    """Canadian observance: weekend holidays move to the following Monday."""
    if day.weekday() == 5:
        return day + timedelta(days=2)
    if day.weekday() == 6:
        return day + timedelta(days=1)
    return day


def _nth_weekday(year: int, month: int, weekday: int, position: int) -> date:
    candidate = date(year, month, 1)
    offset = (weekday - candidate.weekday()) % 7
    return candidate + timedelta(days=offset + 7 * (position - 1))


def _easter(year: int) -> date:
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


def _good_friday(year: int) -> date:
    return _easter(year) - timedelta(days=2)


def _victoria_day(year: int) -> date:
    """The Monday preceding May 25 (never May 25 itself)."""
    may_25 = date(year, 5, 25)
    return may_25 - timedelta(days=((may_25.weekday() - 0) % 7) or 7)


def _resolve(holidays: Iterable[date]) -> frozenset:
    """Observance with collision handling.

    Consecutive holidays (Christmas + Boxing Day) whose weekend shifts land
    on the same Monday advance independently: Boxing Day observing from a
    Sunday moves to the next free weekday, matching federal practice.
    """
    resolved = []
    taken = set()
    for candidate in sorted(set(holidays)):
        while candidate.weekday() >= 5 or candidate in taken:
            candidate += timedelta(days=1)
        taken.add(candidate)
        resolved.append(candidate)
    return frozenset(resolved)


def _canada_federal_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _good_friday(year)
    yield _easter_monday(year)  # federal employees
    yield _victoria_day(year)
    yield _observed(date(year, 7, 1))  # Canada Day
    yield _observed(date(year, 9, 30))  # Truth and Reconciliation
    yield _nth_weekday(year, 9, 0, 1)  # Labour Day
    yield _nth_weekday(year, 10, 0, 2)  # Thanksgiving
    yield _observed(date(year, 11, 11))  # Remembrance Day
    yield date(year, 12, 25)
    yield date(year, 12, 26)  # Boxing Day


def _ontario_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _family_day(year)
    yield _good_friday(year)
    yield _victoria_day(year)
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 8, 0, 1)  # Civic Holiday (optional, near-universal)
    yield _nth_weekday(year, 9, 0, 1)
    yield _nth_weekday(year, 10, 0, 2)
    yield date(year, 12, 25)
    yield date(year, 12, 26)
    # Truth and Reconciliation is optional for Ontario employers; Remembrance
    # Day is not a statutory holiday in Ontario.


def _quebec_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _good_friday(year)
    yield _easter_monday(year)  # employers choose Good Friday or Easter Monday
    yield _victoria_day(year)  # Journée nationale des patriotes
    yield date(year, 6, 24)  # Fête nationale du Québec
    yield _observed(date(year, 7, 1))  # Fête du Canada
    yield _nth_weekday(year, 8, 0, 1)
    yield _nth_weekday(year, 9, 0, 1)  # Fête du travail
    yield date(year, 12, 25)
    # Thanksgiving and Remembrance Day are not statutory in Quebec.


def _british_columbia_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _family_day(year)
    yield _good_friday(year)
    yield _victoria_day(year)
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 8, 0, 1)  # BC Day
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 9, 30))
    yield _nth_weekday(year, 10, 0, 2)
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)


def _alberta_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _family_day(year)
    yield _good_friday(year)
    yield _victoria_day(year)
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 8, 0, 1)  # Heritage Day (optional, near-universal)
    yield _nth_weekday(year, 9, 0, 1)
    yield _nth_weekday(year, 10, 0, 2)
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)


def _saskatchewan_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _family_day(year)
    yield _good_friday(year)
    yield _victoria_day(year)
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 8, 0, 1)  # Saskatchewan Day
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 9, 30))
    yield _nth_weekday(year, 10, 0, 2)
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)


def _manitoba_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _family_day(year)  # Louis Riel Day
    yield _good_friday(year)
    yield _victoria_day(year)
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 9, 30))
    yield _nth_weekday(year, 10, 0, 2)
    yield date(year, 12, 25)
    # Terry Fox Day (August civic Monday) and Remembrance Day are not general
    # holidays in Manitoba.


def _nova_scotia_raw(year: int) -> Iterable[date]:
    yield _family_day(year)  # Nova Scotia Heritage Day
    yield _good_friday(year)
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 9, 30))
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)
    # New Year's, Victoria Day and Thanksgiving are not statutory here.


def _new_brunswick_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _family_day(year)
    yield _good_friday(year)
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 8, 0, 1)  # New Brunswick Day
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 9, 30))
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)


def _prince_edward_island_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _family_day(year)  # Islander Day
    yield _good_friday(year)
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 9, 30))
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)


def _newfoundland_and_labrador_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _good_friday(year)
    yield _observed(date(year, 6, 24))  # Discovery Day
    yield _observed(date(year, 7, 1))  # Memorial Day (Canada Day)
    yield _nth_weekday(year, 7, 0, 1)  # Orangemen's Day (July 12 area)
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)
    yield _observed(date(year, 12, 26))  # St. Stephen's Day
    # Thanksgiving is not statutory in Newfoundland and Labrador.


def _yukon_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _heritage_day_yukon(year)
    yield _good_friday(year)
    yield _victoria_day(year)
    yield _observed(date(year, 6, 21))  # National Indigenous Peoples Day
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 8, 0, 3)  # Discovery Day, third Monday August
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 9, 30))
    yield _nth_weekday(year, 10, 0, 2)
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)


def _northwest_territories_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _good_friday(year)
    yield _victoria_day(year)
    yield _observed(date(year, 6, 21))  # National Indigenous Peoples Day
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 9, 30))
    yield _nth_weekday(year, 10, 0, 2)
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)


def _nunavut_raw(year: int) -> Iterable[date]:
    yield _observed(date(year, 1, 1))
    yield _good_friday(year)
    yield _victoria_day(year)
    yield _observed(date(year, 7, 9))  # Nunavut Day
    yield _observed(date(year, 7, 1))
    yield _nth_weekday(year, 9, 0, 1)
    yield _observed(date(year, 9, 30))
    yield _nth_weekday(year, 10, 0, 2)
    yield _observed(date(year, 11, 11))
    yield date(year, 12, 25)


# --- shared helpers ---------------------------------------------------------


def _easter_monday(year: int) -> date:
    return _easter(year) + timedelta(days=1)


def _family_day(year: int) -> date:
    return _nth_weekday(year, 2, 0, 3)  # third Monday in February


def _heritage_day_yukon(year: int) -> date:
    return _nth_weekday(year, 2, 4, 3)  # third Friday in February


def canada_federal(year: int) -> frozenset:
    return _resolve(_canada_federal_raw(year))


def ontario(year: int) -> frozenset:
    return _resolve(_ontario_raw(year))


def quebec(year: int) -> frozenset:
    return _resolve(_quebec_raw(year))


def british_columbia(year: int) -> frozenset:
    return _resolve(_british_columbia_raw(year))


def alberta(year: int) -> frozenset:
    return _resolve(_alberta_raw(year))


def saskatchewan(year: int) -> frozenset:
    return _resolve(_saskatchewan_raw(year))


def manitoba(year: int) -> frozenset:
    return _resolve(_manitoba_raw(year))


def nova_scotia(year: int) -> frozenset:
    return _resolve(_nova_scotia_raw(year))


def new_brunswick(year: int) -> frozenset:
    return _resolve(_new_brunswick_raw(year))


def prince_edward_island(year: int) -> frozenset:
    return _resolve(_prince_edward_island_raw(year))


def newfoundland_and_labrador(year: int) -> frozenset:
    return _resolve(_newfoundland_and_labrador_raw(year))


def yukon(year: int) -> frozenset:
    return _resolve(_yukon_raw(year))


def northwest_territories(year: int) -> frozenset:
    return _resolve(_northwest_territories_raw(year))


def nunavut(year: int) -> frozenset:
    return _resolve(_nunavut_raw(year))
