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
name the Secret entry holding the DSN, which is mounted into every Master
process as an owner-only file and named by `ARTIO_ORCHESTRA_POSTGRES_DSN_FILE`.

To verify the PostgreSQL server's certificate, set `postgresTls.caSecretName`
(and `caSecretKey`, default `ca.crt`) to the Secret holding its CA. The CA is
mounted at `/var/run/artio-orchestra/postgres-ca/ca.crt` in every container
that holds a DSN, and a DSN names it:
`sslmode=verify-full&sslrootcert=/var/run/artio-orchestra/postgres-ca/ca.crt`.
The master and agent charts take the same option at the same path.

Every secret reaches the Master as a file in the same way, never as an environment
variable: the DSNs, the Kafka SASL password (read from the mounted Kafka Secret
through `ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE`), the HS256 secret under
`master.auth.mode: jwt`, and the notification routes. Artio Orchestra refuses a
secret in a plain variable unless the operator opts in (`ARTIO_ALLOW_ENV_SECRETS=1`;
see "Secrets" in the repository README). The secret volumes use `defaultMode: 0400`,
and the pods' `fsGroup` (`master.fsGroup`, 10001 to match the image) is what lets
the non-root user read them. The pods keep no state volume, so control
replicas roll and may run more than one; the dispatch ledger's per-slot claims
keep every due slot to one dispatch whatever the replicas do. Backups follow
the PostgreSQL chart or managed-service backup policy.

## Evidence keys

The Master refuses a governed run's evidence until it has the public key of the
Agent that signed it. Key ids are Agent ids unless an Agent is set otherwise:

```sh
helm upgrade <release> deploy/helm/master --reuse-values \
  --set-file master.governance.verificationKeys.finance-agent=agent.pem
```

| Value | Default | |
|---|---|---|
| `master.governance.verificationKeys` | `{}` | Key id to public key PEM. Rendered into a ConfigMap; a change restarts the outcome consumer (`ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS`) |
| `master.governance.sourceKeys` | `{}` | Agent id to the key id it is trusted under, where they differ (`ARTIO_ORCHESTRA_GOVERNANCE_SOURCE_KEYS`) |

See docs/governance-handoff.md.

## Retention

| Value | Default | Covers |
|---|---|---|
| `master.retention.days` | 30 | Finished runs, consumed events, released reservations, sent dispatches and sent notifications (`ARTIO_ORCHESTRA_RETENTION_DAYS`) |
| `master.retention.auditDays` | 365 | The operator audit log (`ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS`) |
| `master.retention.batchSize` | 1000 | Rows a purge removes from one table in one transaction (`ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE`) |
| `master.retention.purgeIntervalSeconds` | 3600 | Seconds between purges when nothing is overdue; while rows are, ten (`ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS`) |

The first two are whole days; all are whole numbers, at least 1. Size the database for the audit log with the
guide in docs/retention.md ("Operator audit log").

## Evidence archive

`master.evidenceArchive.enabled` adds three CronJobs that run
`artio-orchestra evidence-archive export` (default every 15 minutes), its
`verify` (default daily) and `audit-log verify` (on the same schedule as `verify`) from the Master image, with the Master's DSN Secret and
service account. Set `uri` to an `s3://bucket/prefix` with Object Lock enabled
(and `s3RetentionDays`, the compliance retention for new segments; the service
account needs write access, and `s3:ListBucket` for `audit-log verify`, through
workload identity) or to a `file://` path
under `mountPath` on the WORM volume named by `existingClaim`. The render fails
if either target is missing what it needs. Results appear in the Master's
`/metrics`; see docs/retention.md.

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
the `ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS` JSON channel-to-URL object. It is mounted
only into the delivery container, as a file named by
`ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS_FILE`: Slack webhook URLs and PagerDuty
routing keys are secrets. Poll, retry, lease, batch, and HTTP timeout values
are independently constrained by the chart schema.

Include an `"sla"` channel in that object — SLA deadline breaches enqueue their
notifications on that channel, and without a route they queue undelivered:

```json
{"sla": "https://hooks.example.test/artio-orchestra-sla", "ops": "https://hooks.example.test/artio-orchestra-ops"}
```

A route is a URL (a plain webhook) or an object whose `type` is `webhook`,
`slack`, `pagerduty` or `email`. Each type takes only its own keys (`type`
and `url`; `routing_key` and `severity` for `pagerduty`; `to` and `from` for
`email`), and a route with any other key is refused at startup, naming it.

Every chart's `values.schema.json` declares `additionalProperties: false` on
each object it describes, so a misspelt values key (`evidenceArchiv`,
`networkPolicy.enable`) fails `helm install` and `helm template` instead of
being ignored. Free-form Kubernetes maps (`resources.limits`, `nodeSelector`,
annotations, labels) stay open.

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

## Native cloud credential exchange

Off by default. `master.identityExchange.enabled` with at least one profile in
`master.identityExchange.profiles` lets jobs name `oidc-exchange:<profile>`
and receive short-lived AWS, GCP or Azure credentials per run
([docs/design/identity-exchange.md](../../../docs/design/identity-exchange.md);
example profiles in `deploy/iam/identity-exchange.example.json`). Profiles
render into a ConfigMap. Profiles using Orchestra-issued tokens need
`issuer.url` (https, no trailing slash) and the Secret `issuer.secretName`
holding `signing-key.pem` (RSA ≥ 2048, mounted 0400 into the scheduler and
outcome-consumer only) and `public-keys.pem` (mounted into the API, which
serves `/.well-known/openid-configuration` and `/.well-known/jwks.json`
unauthenticated while `issuer.serveDiscovery` is true). The clouds must reach
those documents over HTTPS at the issuer URL: route that path through your
ingress, or set `serveDiscovery: false` and host them statically. The Agent
chart's `agent.identityExchange.enabled` must be on as well. Tested against
fake token services, not live clouds.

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
