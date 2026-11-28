# deploy — infrastructure & packaging

Kubernetes-first, multi-cloud. Charts + per-cloud overlays + Terraform + Kafka +
External Secrets. This is where the ~20% cloud-specific glue is isolated from app
code.

`deploy/helm/postgres` is the portable single-writer PostgreSQL option. It
requires deployment-owned auth and TLS Secrets, persists data on a PVC, and can
schedule custom-format backups plus an opt-in restore verification job. Managed
RDS, Cloud SQL, and Azure Database deployments remain overlay/Terraform-owned.

Refs: artio-orchestra-kubernetes-deployment.
