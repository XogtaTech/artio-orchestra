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
containers in one hardened control pod. `master.storageBackend=sqlite` is the
reference mode and shares a ReadWriteOnce state volume. `split` moves only the
registry to the secret-backed PostgreSQL DSN. `postgres` moves every durable
Master store and consumer retry record to PostgreSQL, uses ephemeral pod
scratch, permits multiple rolling control replicas, and relies on the durable
leader lease plus dispatch claims for fencing. Set `master.state.existingClaim`
for SQLite/split state or `master.registry.postgres.*` for PostgreSQL.

In SQLite/split modes, an optional hardened sidecar performs online, checksummed
backups to a dedicated PVC. Configure `master.backup` retention, interval,
storage class, or existing claim. PostgreSQL mode uses the PostgreSQL chart or
managed-service backup policy instead.

Set `master.notifications.secretName` and `secretKey` to a Secret entry containing
the `ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS` JSON channel-to-URL object. The value is exposed
only to the delivery container. Poll, retry, lease, batch, and HTTP timeout values
are independently constrained by the chart schema.

Include an `"sla"` channel in that object — SLA deadline breaches enqueue their
notifications on that channel, and without a route they queue undelivered:

```json
{"sla": "https://hooks.example.test/artio-orchestra-sla", "ops": "https://hooks.example.test/artio-orchestra-ops"}
```

The Kafka Secret contract matches the Agent chart. The values schema rejects
multiple replicas with SQLite/split storage and rejects PostgreSQL storage
without the secret-backed DSN enabled.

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
