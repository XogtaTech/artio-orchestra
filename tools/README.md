# tools — Artio Orchestra CLI and developer tooling

The installed `artio-orchestra` command starts with contract validation:

```bash
artio-orchestra schema validate --repository-root .
artio-orchestra schema validate --repository-root . --json
```

This compiles all production message schemas and checks every governed subject
for full-transitive backward and forward compatibility from the pinned CI
baseline. A non-zero exit status means the checkout must not be released.

Inspect project-scoped Target Environments directly from the Master registry:

```bash
artio-orchestra environment list --database /var/lib/artio-orchestra/master.db --project-id finance
artio-orchestra environment show prod-eks --database /var/lib/artio-orchestra/master.db --project-id finance --json
artio-orchestra environment register --database /var/lib/artio-orchestra/master.db --project-id finance --file environment.json
```

Inspection requires an existing database and never creates one. Detail lookup
uses the same project boundary as the Master API.

Registration accepts the same JSON fields as the Master API: `environment_id`,
`name`, `kind`, `region`, `runtime_identity_ref`, `serving_agents`, and optional
`endpoints`. Replaying an identical definition is idempotent; conflicting or
unknown fields fail without changing the registry.

For PostgreSQL, keep credentials out of process arguments and set the DSN in an
environment variable:

```bash
export ARTIO_ORCHESTRA_POSTGRES_DSN='postgresql://artio-orchestra@postgres.internal/artio-orchestra'
artio-orchestra environment list --project-id finance
```

The PostgreSQL adapter currently covers the authoritative environment/job
registry and all process-owned Master stores. Transfer an existing state database
with credentials supplied through the Master container environment:

```bash
export ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN='postgresql://artio-orchestra@postgres.internal/artio-orchestra'
artio-orchestra storage transfer-sqlite --source /var/lib/artio-orchestra/master.db --json
```

The command refuses non-empty destinations and copies all rows transactionally.
See the [migration runbook](../docs/sqlite-to-postgres.md) before cutover.

Inspect the governed tenant dead-letter topic with the dedicated Strimzi
operator principal:

```bash
export ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS='kafka-bootstrap:9093'
export ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME='artio-orchestra-dead-letter-operator-xogta'
export ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD='...'
export ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION='/var/run/artio-orchestra/ca.crt'
export ARTIO_ORCHESTRA_KAFKA_SSL_CERTIFICATE_LOCATION='/var/run/artio-orchestra/tls.crt'
export ARTIO_ORCHESTRA_KAFKA_SSL_KEY_LOCATION='/var/run/artio-orchestra/tls.key'
artio-orchestra dead-letter inspect --tenant-id xogta --repository-root . --json
```

Inspection reports redacted failure metadata, payload size, and SHA-256 without
printing payload bytes. Use the explicit replay command only after correcting
the terminal cause:

```bash
artio-orchestra dead-letter replay --tenant-id xogta --repository-root . --limit 1 --json
```

Replay accepts only source topics inside the requested tenant namespace. It
publishes the original key and bytes before acknowledging the operator group's
dead-letter offset, so a failed publish remains available for a later attempt.

Generic-DAG dry runs, run tailing, and local kind/Strimzi bootstrap remain
subsequent CLI slices.
