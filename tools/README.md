# tools — Artio Orchestra CLI and developer tooling

The installed `artio-orchestra` command starts with contract validation:

```bash
artio-orchestra schema validate --repository-root .
artio-orchestra schema validate --repository-root . --json
```

This compiles all production message schemas and checks every governed subject
for full-transitive backward and forward compatibility from the pinned CI
baseline. A non-zero exit status means the checkout must not be released.

Inspect project-scoped Target Environments directly from the Master registry
in PostgreSQL (the DSN is read from `ARTIO_ORCHESTRA_POSTGRES_DSN_FILE`, see below):

```bash
artio-orchestra environment list --project-id finance
artio-orchestra environment show prod-eks --project-id finance --json
artio-orchestra environment register --project-id finance --file environment.json
```

Detail lookup uses the same project boundary as the Master API.

Registration accepts the same JSON fields as the Master API: `environment_id`,
`name`, `kind`, `region`, `runtime_identity_ref`, `serving_agents`, and optional
`endpoints`. Replaying an identical definition is idempotent; conflicting or
unknown fields fail without changing the registry.

For PostgreSQL, keep credentials out of process arguments and out of the
environment: put a DSN that carries a password in an owner-only file and name
the file. A DSN without a password (the password in a `passfile=` or
`PGPASSFILE` file, or certificate authentication) is configuration and may be
set in `ARTIO_ORCHESTRA_POSTGRES_DSN` itself.

```bash
install -m 0400 /dev/null ~/.artio-orchestra-dsn   # then write the DSN into it
export ARTIO_ORCHESTRA_POSTGRES_DSN_FILE=~/.artio-orchestra-dsn
artio-orchestra environment list --project-id finance
```

A DSN with a password in `ARTIO_ORCHESTRA_POSTGRES_DSN` is refused unless you pass
`--allow-env-secrets` (or set `ARTIO_ALLOW_ENV_SECRETS=1`); see "Secrets" in the
repository README.

The Master keeps all of its state in that PostgreSQL database; point the
command at the same DSN the Master uses.

Inspect the governed tenant dead-letter topic with the dedicated Strimzi
operator principal:

```bash
export ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS='kafka-bootstrap:9093'
export ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME='artio-orchestra-dead-letter-operator-xogta'
export ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE='/var/run/artio-orchestra/sasl-password'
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

Export a run's signed evidence bundle, verify one offline, and check the
operator audit log ([governance-handoff.md](../docs/governance-handoff.md#checking-a-signature-later),
[retention.md](../docs/retention.md#operator-audit-log)):

```bash
artio-orchestra signed-bundle export --project-id finance --run-id RUN --output run.signed-bundle.json
artio-orchestra signed-bundle verify run.signed-bundle.json --public-key agent.pem
artio-orchestra audit-log verify --archive-uri "$ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_URI"
```

Generic-DAG dry runs, run tailing, and local kind/Strimzi bootstrap remain
subsequent CLI slices.
