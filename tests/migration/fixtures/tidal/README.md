# Tidal fixture provenance

All fixtures in this directory are original, written for this repository.
Group, job and command names are invented; only the TES servlet XML element
names are taken from the format itself.

- `tes_cold_chain_jobs.xml`: command jobs as TES XML job elements, covering
  minute and hour repeat intervals, maximum duration, concurrency, parent
  group, agent-list binding, and an inactive job.
- `finance_close.json`: the Artio Orchestra-defined JSON shape, kept for
  regression.
