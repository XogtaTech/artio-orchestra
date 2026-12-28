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

- `restart` retries a run that fails, **once**: two attempts in all. The retry carries what the attempt that failed was dispatched with, its parameters and the file that released it included, is attempt 1 of the same run, and holds the job's concurrency slot. A run that may have committed rows is never retried.
- `restart_exit_codes` and `restart_error_contains` make restart conditional.
- `partial_rerun` marks the rerun scope for runtimes that support checkpoints.
- `compensating_job_id` queues a compensating job once the run has failed for good: after the retry, if there is one.
- `escalation_channels` sends at most two alerts per channel for a run: one when it fails and is retried, and one when it has failed for good. A run that is not retried gets one, and so does a run whose rows may have committed or whose evidence is outstanding. A retry that succeeds sends nothing.

**Set `restart` or `RERUN` only for a job that can be repeated.** Orchestra knows
that a run may have committed rows from two kinds of job only: a governed one
([governance handoff](governance-handoff.md)), and one that runs `artio-run` and passes its output
on. Of any other job it knows the exit code. When such a job fails, is killed, or
is stopped by its timeout, it is retried as configured, whatever it had done by
then, and it is run again when its Agent ended under it. A job that appends rows and
is neither of the two has to be safe to run twice, or must have no retry.

A governed job is retried only with proof that nothing was committed. One that can be
repeated declares it with `repeatable`, and is then retried as configured.

A `RERUN` action on the schedule follows the same limit, and a job with both a
`RERUN` action and `restart` is still retried once. Other actions on the
schedule run for each attempt that matches them. A job that waits for this
one's `SUCCESS` waits for the retry; one that waits for `FAILURE` or `DONE`
starts at the first failure. There is no `retries` field: the API refuses a value
other than 0.

A job that waits for a file is retried on the file that released it. If that file
is gone, the retry fails and says so. A file releases one run and, with its retry, no
other, whether that run succeeded or failed, whichever replica looks, and however often
the Agent was started since. A file that is written again under the same name is a new
arrival; so is one that you `touch`, which is how you have a file loaded once more. Moving
it out and in again, or copying it, can keep its old time, and then releases nothing. The
Agent forgets a file 400 days after it last saw it.

A watch of control files (`marker`) takes one for each dispatch, the oldest first, because
a run has the parameters of one. With several replicas, or after an Agent was killed, a later
file can be run before an earlier one that still waits for its dispatch: a job that needs
its days in order has to look at the business date itself. Such a job cannot be started with "run now",
which answers `409`: put the file in the watched directory.

## Add a trigger

Create the job schedule through `PUT /projects/{project_id}/jobs/{job_id}/schedule`. A schedule can use time, event, dependency, or manual triggers. Recovery remains on the job definition, so operators can change it without editing trigger or DAG logic.

## Register a job and its schedule together

A registrar that owns both halves (Artio Ingest's Onboard schema page is one)
uses `PUT /projects/{project_id}/jobs/{job_id}/registration` instead of the
two calls above. The body carries `job` (as for `POST /jobs`), `schedule` (as
for the schedule endpoints), `expected_job_version` and
`expected_schedule_version` (the versions read; leave one out when that half
must not exist yet) and a `registration_id` of the caller's choosing.

Both halves are compared at their versions and written in one PostgreSQL
transaction, or neither is: a refused schedule leaves the job as it was, so
the old schedule never dispatches the new job. The scheduler reads each
schedule and its job from one snapshot, so it never sees half of a pair.
Every refusal is a `409` that changes nothing.

`GET` on the same path returns `job`, `schedule` (each null when absent),
the `registration_id` the pair was last written with (null after a plain job
or schedule write) and `inflight`, the job's dispatches with no final outcome
yet. A caller whose `PUT` response was lost reads this back: its
`registration_id` there means its change holds. A `404` from either method
means the Orchestra predates the endpoint.

## Verify

Use `GET /projects/{project_id}/jobs/{job_id}` to inspect the effective definition and `GET /projects/{project_id}/jobs/{job_id}/runs` to verify executions. Custom reports are managed at `/projects/{project_id}/reports` and exported as CSV or JSON.
