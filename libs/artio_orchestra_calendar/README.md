# libs/artio_orchestra_calendar — business-calendar engine

Named calendars with holidays, fiscal/working-day rules, nth-business-day.
Parity bar = **Control-M rule-based calendars**.

## What to build here
- Calendar model + resolver that `business_calendar_id` / `include_calendar` /
  `exclude_calendar` / `nth_business_day` evaluate against.
- Consumed by the Master scheduler for T1 time/calendar triggers.

Refs: artio-orchestra-scheduling-model § T1, artio-orchestra-scheduler-mapping (calendar gap).

## Implemented foundation

`artio_orchestra_calendar` provides immutable named calendars with IANA time zones,
working weekdays, holidays, explicit business-day overrides, positive/negative
nth-business-day resolution, and include/exclude evaluation through a calendar
registry. The Master scheduler consumes this package; calendars are not evaluated
inside agents or job code.
