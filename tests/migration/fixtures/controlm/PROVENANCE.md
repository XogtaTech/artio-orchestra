# Control-M fixture provenance

All fixtures in this directory are original, written for this repository.
Folder, job, server and command names are invented; only the Control-M JSON
key names are taken from the format itself.

- `finance_close.json`: the durable round-trip corpus.
- `depot_nightly_flow.json`: `Defaults.Job` scoping with an `If`/`Mail` block,
  `MonthDays` + `WeekDays` + `Months` scheduling, a `Job:Script` using the
  `FilePath`/`FileName` spelling, and a `Type: Flow` sequence.
- `depot_maintenance_subfolders.json`: `SubFolder` nesting, scalar folder
  metadata, and manually ordered jobs.
