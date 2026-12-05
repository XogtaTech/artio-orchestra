# deploy/helm/master — Master chart

Chart for the on-prem control plane: api, scheduler, dispatcher, registry,
outcome_consumer, Master Airflow, and its metadata Postgres. Single hardened
release.

## Implemented chart

The current chart pins official Airflow `1.22.0`, uses KubernetesExecutor and a
triggerer, disables bundled Postgres, and requires an external TLS metadata
database. It also deploys the executable outcome consumer with no service-account
token, non-root execution, dropped capabilities, a read-only root filesystem,
and Kafka mTLS/SCRAM material from a referenced Secret.

The Master API, scheduler, and notification-delivery worker run as separate
containers in one hardened control pod. Every durable Master store and consumer
retry record lives in PostgreSQL: `master.postgres.secretName` and `secretKey`
name the Secret entry holding the DSN, which every Master process reads as
`ARTIO_ORCHESTRA_POSTGRES_DSN`. The pods keep no state volume, so control
replicas roll and may run more than one; the dispatch ledger's per-slot claims
keep every due slot to one dispatch whatever the replicas do. Backups follow
the PostgreSQL chart or managed-service backup policy.

## Scheduler replicas and scheduling units

Every control pod runs a scheduler, so `master.replicas` is the number of
scheduler replicas, and each one schedules: the work is partitioned rather
than fenced to one leader.

The partition unit is the Agent. Every Agent is its own scheduling unit,
unless an administrator puts several in a named group
(`POST /projects/{project_id}/agent-groups`, admin role), which makes them one
unit. Agents serving the same target environment are always one unit, since a
job may run on any of them. A job belongs to the unit of its environment's
Agents; a job whose environment is unknown belongs to a fallback unit, which
some replica always holds.

Each replica keeps a heartbeat and a lease per unit it holds
(`scheduler_replicas` and `scheduler_leader_lease` in PostgreSQL), renewing all
of them in one statement per poll. With U units and R live replicas, each
holds floor(U/R) or floor(U/R)+1 of them; a replica that joins is given its
share as the others release their surplus, and a replica that stops (or dies)
loses its units to the others once its leases expire
(`master.scheduler.leaderLeaseSeconds`; at once on a clean shutdown).

What that means for sizing:

- One replica holds every unit and schedules exactly as a single scheduler.
- Replicas beyond the number of units add nothing: a unit is never split, so
  an estate with three Agents gets at most three working schedulers, and one
  large Agent is one replica's work however many replicas there are. Group
  small Agents so units are of similar size; the split balances unit counts,
  not jobs.
- The dispatch-outbox publisher runs in every replica; its records are
  claimed under a lease, so replicas never publish one twice. Retention purges
  run in one replica only, whichever holds the `scheduler:coordinator` lease.
- `master.scheduler.leaderLeaseSeconds` bounds how long a dead replica's units
  go unscheduled; keep it a few poll intervals long, since a pass that
  outlasts it lets another replica take the unit over mid-pass (harmless, as
  claims still decide, but wasted work).

Set `master.notifications.secretName` and `secretKey` to a Secret entry containing
the `ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS` JSON channel-to-URL object. The value is exposed
only to the delivery container. Poll, retry, lease, batch, and HTTP timeout values
are independently constrained by the chart schema.

Include an `"sla"` channel in that object — SLA deadline breaches enqueue their
notifications on that channel, and without a route they queue undelivered:

```json
{"sla": "https://hooks.example.test/artio-orchestra-sla", "ops": "https://hooks.example.test/artio-orchestra-ops"}
```

The Kafka Secret contract matches the Agent chart. The values schema requires
the PostgreSQL Secret reference.

The API joins routed Child references with the latest Kafka heartbeat projection
at `GET /projects/{project_id}/child-airflows/health`. Configure the authoritative
freshness window with `master.api.heartbeatStaleSeconds`; raw heartbeat records
remain available separately for diagnostics.

The API uses separate `/health/live` and dependency-aware `/health/ready`
probes. Scheduler, notification-delivery, and outcome-consumer containers write
an atomic heartbeat only after a successful loop cycle; exec probes reject it
after `master.health.workerMaxAgeSeconds`. This detects blocked workers and
dependency failures instead of treating OpenAPI schema delivery as readiness.

Set `master.serviceAccount.name` and `annotations` to bind an existing cloud
workload identity, or leave `create: true` for the chart to create the annotated
ServiceAccount. `master.podLabels` supports identity-webhook selectors such as
Azure Workload Identity. Service-account token automount remains disabled; these
hooks do not place cloud credentials or application secrets in chart values.

## Network isolation

`master.networkPolicy.ingressEnabled` defaults to true. Artio Orchestra Master pods deny
all ingress, then the control pod admits API traffic on its configured port from
same-namespace pods. Set `apiIngressNamespaceSelector` to admit a labeled
ingress-controller or operator namespace; background workers remain ingress-dark.

Egress enforcement is opt-in because Kubernetes NetworkPolicy cannot match the
Kafka, PostgreSQL, or webhook DNS names configured by this chart. Before setting
`egressEnabled: true`, provide every required destination as a CIDR, port, and
protocol in `egressRules`; DNS to `kube-system` is allowed automatically. The
values schema rejects enabled egress with an empty allowlist. Use Cilium/Calico
FQDN policy or an egress proxy where destination IPs are dynamic.

## Operator console

`master.api.console.enabled` (default true) serves the built console from the
Master API pod at `/`, with runtime configuration from `/ui-config.js`. The
bus label follows the transport (`Kafka` or `PostgreSQL`). Authentication
follows `master.auth.mode`: `header` works immediately; `jwks`/`jwt`
deployments must inject a session token into the page
(`window.__ARTIO_ORCHESTRA_API_TOKEN__`) through their identity proxy — until the
browser OIDC flow ships, the console shows an explicit authentication banner
instead of failing with opaque 401s.
