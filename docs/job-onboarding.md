# Self-service job onboarding

Artio Orchestra job definitions are API-managed data. Onboarding does not require a DAG or a Artio Orchestra deployment.

## Prerequisites

An administrator registers a target environment once. Operators then need the project-scoped API headers and an image or artifact that the environment can launch.

## Register a job

The versioned example at `tests/fixtures/job-definition-v1.json` is a complete batch job. Submit it with:

```bash
curl -X POST http://localhost:8000/projects/finance/jobs \
  -H 'Content-Type: application/json' \
  -H 'X-Artio-Orchestra-Project-ID: finance' \
  --data @tests/fixtures/job-definition-v1.json
```

The response includes `version: 1`. Updates use optimistic concurrency:

```bash
curl -X PUT 'http://localhost:8000/projects/finance/jobs/daily-ledger?expected_version=1' \
  -H 'Content-Type: application/json' \
  -H 'X-Artio-Orchestra-Project-ID: finance' \
  --data @tests/fixtures/job-definition-v1.json
```

## Configure recovery

`recovery_policy` is independent of a DAG:

- `restart` enables failure restart.
- `restart_exit_codes` and `restart_error_contains` make restart conditional.
- `partial_rerun` marks the rerun scope for runtimes that support checkpoints.
- `compensating_job_id` queues a compensating job.
- `escalation_channels` routes one idempotent notification per channel.

## Add a trigger

Create the job schedule through `PUT /projects/{project_id}/jobs/{job_id}/schedule`. A schedule can use time, event, dependency, or manual triggers. Recovery remains on the job definition, so operators can change it without editing trigger or DAG logic.

## Verify

Use `GET /projects/{project_id}/jobs/{job_id}` to inspect the effective definition and `GET /projects/{project_id}/jobs/{job_id}/runs` to verify executions. Custom reports are managed at `/projects/{project_id}/reports` and exported as CSV or JSON.
