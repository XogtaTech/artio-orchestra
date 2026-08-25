from calendar import monthrange
from dataclasses import dataclass
from datetime import date, timedelta
from typing import Dict, FrozenSet, Iterable, Optional, Tuple
from zoneinfo import ZoneInfo


@dataclass(frozen=True)
class BusinessCalendar:
    calendar_id: str
    time_zone: str
    working_weekdays: FrozenSet[int] = frozenset({0, 1, 2, 3, 4})
    holidays: FrozenSet[date] = frozenset()
    additional_business_days: FrozenSet[date] = frozenset()
    version: int = 1

    def __post_init__(self) -> None:
        if not self.calendar_id.strip():
            raise ValueError("calendar_id is required")
        ZoneInfo(self.time_zone)
        if not self.working_weekdays or not self.working_weekdays <= set(range(7)):
            raise ValueError("working_weekdays must contain ISO weekday indexes 0 through 6")
        if self.holidays & self.additional_business_days:
            raise ValueError("a date cannot be both a holiday and an additional business day")
        if self.version < 1:
            raise ValueError("version must be at least one")

    def is_business_day(self, candidate: date) -> bool:
        if candidate in self.additional_business_days:
            return True
        return candidate.weekday() in self.working_weekdays and candidate not in self.holidays

    def business_days(self, year: int, month: int) -> Tuple[date, ...]:
        last_day = monthrange(year, month)[1]
        return tuple(
            candidate
            for day in range(1, last_day + 1)
            if self.is_business_day(candidate := date(year, month, day))
        )

    def nth_business_day(self, year: int, month: int, position: int) -> date:
        if position == 0:
            raise ValueError("business-day position cannot be zero")
        days = self.business_days(year, month)
        index = position - 1 if position > 0 else position
        try:
            return days[index]
        except IndexError as error:
            raise ValueError(
                "month does not contain business-day position {}".format(position)
            ) from error

    def next_business_day(self, candidate: date, include_candidate: bool = False) -> date:
        current = candidate if include_candidate else candidate + timedelta(days=1)
        while not self.is_business_day(current):
            current += timedelta(days=1)
        return current


class CalendarRegistry:
    def __init__(self, calendars: Iterable[BusinessCalendar] = ()) -> None:
        self._calendars: Dict[str, BusinessCalendar] = {}
        for calendar in calendars:
            self.register(calendar)

    def register(self, calendar: BusinessCalendar) -> None:
        existing = self._calendars.get(calendar.calendar_id)
        if existing is not None and existing != calendar:
            raise ValueError("calendar {} already exists".format(calendar.calendar_id))
        self._calendars[calendar.calendar_id] = calendar

    def get(self, calendar_id: str) -> BusinessCalendar:
        try:
            return self._calendars[calendar_id]
        except KeyError as error:
            raise KeyError("unknown business calendar: {}".format(calendar_id)) from error

    def evaluate(
        self,
        candidate: date,
        business_calendar_id: Optional[str] = None,
        include_calendar: Optional[str] = None,
        exclude_calendar: Optional[str] = None,
        nth_business_day: Optional[int] = None,
    ) -> bool:
        if business_calendar_id:
            calendar = self.get(business_calendar_id)
            if not calendar.is_business_day(candidate):
                return False
            if nth_business_day is not None:
                return candidate == calendar.nth_business_day(
                    candidate.year, candidate.month, nth_business_day
                )
        if include_calendar and not self.get(include_calendar).is_business_day(candidate):
            return False
        if exclude_calendar and self.get(exclude_calendar).is_business_day(candidate):
            return False
        return True
