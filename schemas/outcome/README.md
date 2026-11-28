# schemas/outcome — ④ outcome (Child → Master)

The result the Child produces back to the results topic, plus streamed progress.

## Fields
- **Job details:** `job_id`, `run_id`, `project_id`.
- **Job outcomes:** `status` (success|failed|running|skipped), `started_at`,
  `ended_at`, `duration`, `error`, `metrics`.
- **Downstream outcome needs:** `outputs`/`artifact_refs`, `produced_datasets`,
  `downstream_signals`.
- `extra_attributes` — project-specific result data.
- `message_type: outcome.progress` for real-time streaming updates.

Refs: artio-orchestra-message-contract § ④, artio-orchestra-fundamentals-sketches ④.
