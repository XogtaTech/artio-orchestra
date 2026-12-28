# Operator quickstart

The loop this document covers: **define a job → run it now → find out what
happened → fix it**. Everything happens through the Master API (or the
console served on the same port); no DAG files are ever written or deployed.

Prerequisites: a running Master (API on `:8080`), at least one registered
agent, and an operator principal. Header-auth examples below; JWKS
deployments send `Authorization: Bearer <token>` instead of the audit headers.

```sh
MASTER=http://localhost:18080
PROJECT=finance
OPERATOR=you@company.example
ROLES=artio-orchestra-admins   # step 1 is a settings change; steps 2 onward are not
auth() { curl -sS -H "X-Artio-Orchestra-Project-ID: $PROJECT" -H "X-Artio-Orchestra-Operator-ID: $OPERATOR" \
              -H "X-Artio-Orchestra-Operator-Roles: $ROLES" "$@"; }
```

**Step 1 needs the administrator role; the rest do not.** Registering an
environment says where jobs run and as which identity, so it belongs to
whoever administers the installation — see `docs/AUTHORIZATION.md`. Defining a
job, scheduling it and asking for a run are an operator's own work and need
only the write role. If you are following this against somebody else's Master,
step 1 has probably been done for you and `ROLES` can be left out.

## 1. Place work: register a target environment

An environment says *where* jobs run and *which agents* serve it.

```sh
auth -X POST "$MASTER/projects/$PROJECT/environments" \
  -H 'Content-Type: application/json' -d '{
    "environment_id": "prod-eks",
    "name": "Finance production",
    "kind": "K8S_CLUSTER",
    "region": "us-east-1",
    "runtime_identity_ref": "irsa:finance-runner",
    "serving_agents": ["finance-agent-a"],
    "endpoints": {"airflow": "https://airflow.finance.internal"}
  }'
```

## 2. Define the job

A job is data: runtime, placement, command, timeout. No DAG.

```sh
auth -X POST "$MASTER/projects/$PROJECT/jobs" \
  -H 'Content-Type: application/json' -d '{
    "job_id": "daily-ledger",
    "name": "Daily ledger",
    "job_type": "batch",
    "launch_spec": {
      "runtime_type": "PYTHON",
      "target_environment_ref": "prod-eks",
      "execution_mode": "LOCAL_POD",
      "image": "registry.example/ledger:2026.08",
      "command": ["python", "-m", "ledger"],
      "args": ["--date", "{{ run_date }}"],
      "env": {"MODE": "prod"}
    },
    "priority": 50,
    "timeout_seconds": 900,
    "recovery_policy": {"restart": true},
    "enabled": true
  }'
```

## 3. Schedule it, and run it now

A schedule routes the job through a Child Airflow with a time or event
trigger; dependencies, calendars, SLA guards, and resources attach here.
Every job needs one, because the routing is in it: "run now" on a job without
a schedule is refused (409). For a job that only ever runs when asked, give it
a time that never comes, such as `"cron": "0 0 30 2 *"`.

Business calendars come as rule-generated presets — all Canadian federal and
provincial/territorial calendars, US federal, England & Wales banking,
euro-area TARGET, and Japanese public holidays (lunar-based regions add
their own dates):

```sh
auth "$MASTER/calendar-presets"
auth -X POST "$MASTER/projects/$PROJECT/calendars/presets/ca-federal" \
  -H 'Content-Type: application/json' -d '{"years": [2026, 2027]}'
```

```sh
auth -X POST "$MASTER/projects/$PROJECT/jobs/daily-ledger/schedule" \
  -H 'Content-Type: application/json' -d '{
    "tenant_id": "xogta",
    "child_airflow_ref": "finance-child",
    "environment_name": "production",
    "time_trigger": {"time_zone": "UTC", "cron": "0 6 * * 1-5"},
    "misfire_policy": "SKIP"
  }'

# Run it now, whatever the schedule says:
auth -X POST "$MASTER/projects/$PROJECT/jobs/daily-ledger/runs"
```

## 4. Watch it land

Run requests move `PENDING → DISPATCHED`, then outcomes project in:

```sh
auth "$MASTER/projects/$PROJECT/run-requests?limit=10"
auth "$MASTER/projects/$PROJECT/runs?limit=100"
auth "$MASTER/projects/$PROJECT/runs?job_id=daily-ledger&limit=20"
```

The console shows the same projections (`/` on the Master); runs refresh
automatically every 15 seconds.

## 5. Debug failures

**Run failed** — the run record carries exit code, error text, and metrics:

```sh
auth "$MASTER/projects/$PROJECT/jobs/daily-ledger/runs?limit=5"
```

Local executions stream stdout/stderr to per-run log files on the agent
(`agent.logs.enabled` in the agent chart, one file per message ID under
`/var/lib/artio-orchestra/logs`). Read them where the pod ran. The image has
no shell or `ls`, so use its Python:

```sh
kubectl exec -n artio-orchestra deploy/artio-orchestra-agent -- \
  python -c "import os; print(*sorted(os.listdir('/var/lib/artio-orchestra/logs')), sep='\n')"
kubectl exec -n artio-orchestra deploy/artio-orchestra-agent -- \
  python -c "import sys; print(open(sys.argv[1]).read())" /var/lib/artio-orchestra/logs/<message-id>.log
```

**Run committed, evidence pending** (`COMMITTED_PENDING`) — an artio-run job
exited 3: its rows are in the destination and its evidence, checkpoint or
archive is not. Do not rerun it; Orchestra never retries it, and its
dependants wait. The run's `evidence` says what is pending and artio-run's
guidance. Rebuild the bundle with `artio-run evidence retry` and submit it
(`python -m artio_orchestra_agent.evidence submit`); the run then succeeds.
See [governance-handoff.md](governance-handoff.md#committed-evidence-pending-artio-run-exit-3).
A run is that too when its signals or parameters were too large for one message of
Kafka. Its `guidance` and its alert name them: start the jobs that wait for them with
Run now, and do not run the job again. Where nothing else is pending there is no bundle to
deliver, and the run stays as it is.

**Evidence `REJECTED`**: the Master refused the run's evidence, and
`run_state.evidence_error` says why. Fix the cause, then replay the run's dead
letter (below); the run then succeeds.

**Job never started** — check what the scheduler is waiting on. Blocked
gates include job-disabled, dependencies, events, resources, and SLA
windows; the console's Overview surfaces schedule state per job.

**Record quarantined** — malformed or repeatedly failing records land in the
dead-letter topic with capped backoff first:

```sh
artio-orchestra dead-letter inspect --tenant-id xogta --limit 10 --json
artio-orchestra dead-letter replay --tenant-id xogta --limit 10 --json
artio-orchestra dead-letter replay --tenant-id xogta --dead-letter-id <id>
```

`replay` republishes records back to their source topics; run it after fixing
the underlying cause. It reads the bus the Master's own variables name, so the
outcome consumer's pod is a place to run it from:

```sh
kubectl exec -n artio-orchestra deploy/artio-orchestra-master-outcome-consumer -- \
  artio-orchestra dead-letter inspect --tenant-id xogta
```

`--dead-letter-id` replays that one and leaves the rest. It is for the
PostgreSQL transport, where `inspect` only reads. Kafka reads the topic in
order: each command goes on from where it last stopped.

(Quarantine visibility in the console itself is a known gap; the CLI is the
interface today.)

**Agent unhealthy** — heartbeat staleness drives both the health projection
and Kubernetes probes:

```sh
auth "$MASTER/projects/$PROJECT/child-airflows/health"
kubectl get pods -n artio-orchestra -l app.kubernetes.io/name=artio-orchestra-agent
```

**Agent paused** — its database or its message broker does not answer. It lives, its
local jobs run on, and it takes no new work until the answer comes; restarting it helps
nothing and costs those jobs. When only the journal's database is away, its heartbeat
says so: the child is `PAUSED` in the health projection and the console, with
`paused_since` and `paused_reason`. When the bus itself is away no heartbeat can arrive,
and the child turns `STALE`; the Agent's log has `paused: ...`, an error every ten
minutes with what to look at, and, once it is over, `goes on after ...`.

A server says that it refuses a password in its own language, and the Agent does not
know them all. So a pause that does not end can also be a password that was changed: put
the new one in the Agent's secret file, which is read again for each new connection, or
restart the Agent.

An Agent that takes no work because it is about to stop is `PAUSED` as well, with that as
the reason, until its local jobs have ended. A child has one row: with several replicas
it shows the one that reported last, so it can change to and fro while only one is
paused.

## 6. Cancel

Pending requests cancel before dispatch; active remote runs cancel through
the durable control path:

```sh
auth -X DELETE "$MASTER/projects/$PROJECT/run-requests/<request-id>"
auth -X POST "$MASTER/projects/$PROJECT/runs/<run-id>/cancel" \
  -H 'Content-Type: application/json' -d '{"reason":"bad input date"}'
```

## Where to look when something is off

| Symptom | First stop |
| --- | --- |
| Run stuck RUNNING | Agent logs + `child-airflows/health`; stale heartbeats mean a blocked worker |
| Request never DISPATCHED | Scheduler gates (dependencies/resources), or no scheduler replica holds the job's scheduling unit (`scheduler_leader_lease`, `scheduler:unit:*` rows); check `/metrics` worker counters |
| Outcomes missing but job ran | Outcome topic lag — postgres transport: `artio_orchestra_bus_lag` on `/metrics`; kafka: consumer group lag |
| Everything 401 | Auth mode vs. console token injection (see master chart README) |
