# AutoSys fixture provenance

All fixtures in this directory are original, written for this repository.
Job, machine and command names are invented; only the JIL keywords are taken
from the format itself.

- `finance_close.jil`: the durable round-trip corpus.
- `warehouse_nightly.jil`: an autorep-style dump with comment banners,
  `insert_machine`, `update_job` and `delete_job` blocks, nested boxes, file
  watchers, split `job_type` lines, word and symbolic condition operators,
  lookbacks, exit codes, minute-threshold alarms, and the `notrunning()` and
  nested mixed-logic conditions the importer rejects.
