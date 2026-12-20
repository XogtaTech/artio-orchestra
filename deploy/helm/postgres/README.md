# deploy/helm/postgres — portable PostgreSQL

This chart provisions a single-writer PostgreSQL 17 instance for Artio Orchestra control
plane state or isolated Airflow metadata. Managed-per-cloud alternatives
(RDS/Cloud SQL/Azure Database) remain overlay-owned; this chart is the portable
installation path. PostgreSQL is persistence only, never the Master/Child
communication bus.

## Required secrets

Credentials are deployment-owned and must be supplied through
`postgres.auth.existingSecret`, whose key defaults to `password`. TLS is enabled
by default and requires `postgres.tls.existingSecret` containing `tls.crt`,
`tls.key`, and `ca.crt`. External Secrets Operator can materialize both secrets
without putting credentials in Helm values.

## Pod security

Every container runs as uid/gid 10070 (`postgres.podSecurityContext`) with the
`RuntimeDefault` seccomp profile, a read-only root filesystem, all capabilities
dropped and no privilege escalation; the server writes its socket and lock file
to an emptyDir at `/var/run/postgresql`, and temporary files to an emptyDir at
`/tmp`. The password is mounted as a file, never set as an environment
variable, and no pod mounts a service account token. Images are pulled by the
digest in `postgres.image.digest` (and the backup and restore-test
equivalents); bump the tag and the digest together.

## Backups and restore verification

The enabled backup CronJob writes PostgreSQL custom-format dumps to a dedicated
PVC and removes files older than `postgres.backup.retentionDays`. Set
`postgres.restoreTest.enabled: true` and provide
`postgres.restoreTest.existingBackupClaim` to schedule a disposable database
restore check; the job restores the newest dump into a temporary database and
drops it only after `pg_restore` succeeds. For production, copy the backup PVC
to encrypted object storage or use a managed PostgreSQL backup service before
declaring disaster recovery complete.

The chart intentionally uses one replica and `ReadWriteOnce`; HA PostgreSQL
failover is delegated to managed services or a dedicated PostgreSQL operator.
