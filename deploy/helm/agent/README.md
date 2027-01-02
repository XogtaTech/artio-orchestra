# deploy/helm/agent — Agent chart

Chart for a Child agent: consumer, generic_dag, drivers, local_triggers, reporter,
Child Airflow (+ triggerer). Parametrized by which Target Environment(s) it serves.

## Implemented chart

The chart pins the official Apache Airflow chart `1.22.0` (Airflow `3.2.2`), uses
KubernetesExecutor, enables the triggerer, disables bundled Postgres, and mounts
the single `artio_orchestra_generic` DAG. The separate Artio Orchestra consumer deployment is
non-root, drops Linux capabilities, uses a read-only root filesystem, and reads
Kafka credentials only from a referenced Secret.

The Agent execution journal, consumer retry history and managed-runtime results
live in PostgreSQL. They preserve run IDs, completed-message deduplication, and
managed-runtime handles across pod restarts. On the kafka transport set
`agent.journal.secretName` and `secretKey` to the Secret entry holding the DSN
(mounted as a file and named by `ARTIO_ORCHESTRA_JOURNAL_DATABASE_FILE`); on the
postgres transport the bus database holds them, mounted the same way and named by
`ARTIO_ORCHESTRA_BUS_DATABASE_FILE`. The `ReadWriteOnce` PVC at `/var/lib/artio-orchestra`
(`agent.state`) now only holds job logs when `agent.logs` is enabled.

To verify the PostgreSQL server's certificate, set `postgresTls.caSecretName`
(and `caSecretKey`, default `ca.crt`) to the Secret holding its CA. The CA is
mounted at `/var/run/artio-orchestra/postgres-ca/ca.crt` in every container
that holds a DSN, and a DSN names it:
`sslmode=verify-full&sslrootcert=/var/run/artio-orchestra/postgres-ca/ca.crt`.
The master and agent charts take the same option at the same path.

The Secret must hold `ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME`,
`ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD`, `ca.crt`, `tls.crt`, and `tls.key`. It is
mounted read-only at `/var/run/artio-orchestra/kafka`: the TLS files and the
password are read from there (the password through
`ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE`), and only the username, which is not a
secret, becomes a variable.

Every secret reaches the Agent as an owner-only file, never as an environment
variable: Artio Orchestra refuses a secret in a plain variable unless the operator
opts in (`ARTIO_ALLOW_ENV_SECRETS=1`; see "Secrets" in the repository README). The
secret volumes use `defaultMode: 0400`, and the pod's `fsGroup` (`agent.fsGroup`,
or `agent.scratch.fsGroup` with a scratch disk) is what lets the image's non-root
user read them. `agent.extraEnvFrom` still becomes environment: it is for the
cloud identity of the jobs the Agent runs, which their own SDKs read, and Orchestra
does not read it. The image must include the `schemas/` tree at
`/app/schemas` so the runtime codec loads the authoritative contracts.

The published image is distroless: Python and the Agent, with no shell,
package manager or JVM. Local jobs run as argv with no shell, so `PYTHON` jobs
and commands such as `["python", ...]` run in it. `SHELL` and `JAR` jobs need
a runtime image (`runtime_images/`) or a managed runtime. To inspect the pod,
use `kubectl exec ... -- python -c ...`.

Set the external metadata database connection, agent image, tenant/project, Kafka
endpoint/Secret, and served Target Environment IDs before installation. Never put
database or Kafka passwords in values files committed to Git.

Set `agent.childAirflowRef` to the schedule routing reference. The consumer
publishes immediately and every `agent.heartbeatSeconds`; Airflow and generic DAG
versions, executor, and triggerer state come from chart values and are reported
as typed heartbeat metadata.

## Managed runtimes and job logs

`agent.managedRuntimes` enables managed-service execution alongside local runs.
The chart accepts only `lambda`, `glue`, and `emr` — the runtimes constructible
from a bare AWS SDK client — and renders `ARTIO_ORCHESTRA_MANAGED_RUNTIMES` only when the
list is non-empty. The agent image must include the AWS SDK extra
(`pip install 'artio-orchestra[aws]'`); Databricks, Dataproc, and Azure Synapse require
provider-specific session wiring in the image entrypoint and are deliberately
not enabled through values alone. Invocation results persist next to the
execution journal in PostgreSQL, so an agent restart between submit and
finalize still delivers the terminal outcome. A Lambda function has 90 seconds to
answer: a longer one is not invoked again, and its run ends as `FAILED`, saying that
its end is not known.

A Glue job with `MaxRetries` is started again by Glue itself, as a run that the Agent
does not know: set it to 0, and let Orchestra retry.

`agent.logs.enabled` streams per-run stdout/stderr to files under
`agent.logs.path` (default `/var/lib/artio-orchestra/logs`) on the existing state claim,
where output reaches disk while the job is still running and memory capture
stays bounded at 1 MiB per stream. Log files follow the state-claim lifecycle;
size the claim for expected log retention.

`agent.stopLimitSeconds` (600) is how long an Agent that is told to stop lets its
local jobs run on; it takes no new work meanwhile. The pod's
`terminationGracePeriodSeconds` is that and 60 seconds, so an upgrade can take as
long. Set it to what your longest local job needs. See "When an Agent ends under a
local job" in [docs/governance-handoff.md](../../../docs/governance-handoff.md).

The Agent writes an atomic local readiness heartbeat after a successful consume
cycle. Its readiness and liveness probes reject stale progress after
`agent.health.workerMaxAgeSeconds`, so a blocked Kafka or execution loop is not
reported as healthy merely because the Python process still exists.

Set `agent.serviceAccount.name` and `annotations` to bind an existing cloud
workload identity, or leave `create: true` for the chart to create the annotated
ServiceAccount. `agent.podLabels` supports identity-webhook selectors. Runtime
pod identity remains separately configurable through the Airflow Kubernetes
worker service account. Service-account token automount remains disabled on the
Artio Orchestra consumer, and no cloud credentials belong in chart values.

`agent.identityExchange.enabled` turns on the native cloud credential exchange
([docs/design/identity-exchange.md](../../../docs/design/identity-exchange.md)):
the Agent redeems `oidc-exchange:` dispatches with AWS STS, Google STS / IAM
Credentials or Microsoft Entra just before the run and writes the credentials
under the memory-backed volume below, removed when the run ends. It contacts
only the public token-service hosts and the origins in
`agent.identityExchange.allowedEndpoints` (allow them in
`agent.networkPolicy.egressRules` if egress is restricted).
`agent.identityExchange.upstreamToken` projects the Agent's own
service-account token for profiles with an upstream `token_source`. Tested
against fake token services, not live clouds.
`agent.identityExchange.issuer` names the Master's issuer URL and a Secret in
this namespace with its public key bundle (`public-keys.pem` only); the Agent
verifies every Orchestra-signed token against it, and that the token was
minted for this run and this Agent, before delivering or exchanging it.
Without it such runs are refused.

The consumer mounts a `Memory`-backed `emptyDir` at
`/var/run/artio-orchestra/runtime-credentials` for per-run Vault credential files. Configure
the Agent composition root with an authenticated Vault client and inject
`VaultFileCredentialSessionFactory(VaultCredentialResolver(client),
root=Path("/var/run/artio-orchestra/runtime-credentials"))`. The factory writes mode-`0600`
JSON, exposes only `ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE` to the local runtime, and
revokes and deletes the lease at terminal completion or driver failure. Do not
replace this mount with persistent storage.

## Network isolation

`agent.networkPolicy.ingressEnabled` defaults to true and denies all inbound
traffic to the Agent, which exposes no service. This policy selects only the
Artio Orchestra Agent pod and does not alter the bundled Airflow workloads.

Egress enforcement is opt-in because standard Kubernetes NetworkPolicy cannot
match Kafka, object-store, secret-provider, or managed-runtime DNS names. Supply
all required CIDR, port, and protocol tuples in `egressRules` before enabling it;
DNS to `kube-system` is allowed automatically and the schema rejects an empty
allowlist. Dynamic destinations require CNI FQDN policy or an egress proxy.

## Retention

| Value | Default | Covers |
|---|---|---|
| `agent.retention.days` | 30 | Completed executions, the retry history of acknowledged records, and managed-runtime results no execution still needs (`ARTIO_ORCHESTRA_RETENTION_DAYS`) |
| `agent.retention.batchSize` | 1000 | Rows a purge removes from one table in one transaction (`ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE`) |
| `agent.retention.purgeIntervalSeconds` | 3600 | Seconds between purges when nothing is overdue; while rows are, ten (`ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS`) |

All are whole numbers, at least 1. They win over the same variables from
`agent.extraEnvFrom`. Agents that share a journal database purge each other's
rows, so give them the same `days`. docs/retention.md says what is never purged.
