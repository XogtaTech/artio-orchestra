# deploy/overlays/gke

GKE values and External Secrets resources for Google Cloud deployment.

- `master-values.yaml` binds the Master image to Artifact Registry, state to a
	`premium-rwo` Persistent Disk, Airflow metadata to a secret-backed Cloud SQL
	for PostgreSQL connection, and control pods to a Google service account
	through Workload Identity.
- `agent-values.yaml` configures separate Google service accounts for the Agent
	and Airflow Kubernetes runtime pods and registers a GKE target-environment
	reference.
- `secret-manager.yaml` uses External Secrets Operator with Workload Identity
	to materialize Kafka, notification, and Airflow metadata Secrets from Google
	Secret Manager. Apply only the `ExternalSecret` resources needed in each
	namespace.

Replace every `REPLACE_*` token before installation. The Airflow metadata secret
values named `connection` are SQLAlchemy URLs for Cloud SQL for PostgreSQL and
must require TLS, for example `?sslmode=require`. Kafka Secret Manager secrets
are JSON objects whose properties become Secret keys, including TLS files and
any SASL settings required by the chart contract.

Enable Workload Identity Federation for GKE and grant each Kubernetes service
account permission to impersonate only its matching Google service account.
Grant Artifact Registry Reader to the node or workload identity used for image
pulls. Grant GCS data-plane permissions only to runtime identities;
GCS is job artifact/object storage, while all Master state and the Agent
execution journal live in PostgreSQL (the `artio-orchestra-master-postgres` and
`artio-orchestra-agent-journal` Secrets). Ensure the `premium-rwo` StorageClass
and Cloud SQL connectivity are available before deploying.

Install with the shared charts after applying the Secret Manager resources:

```bash
helm upgrade --install artio-orchestra-master deploy/helm/master -f deploy/overlays/gke/master-values.yaml
helm upgrade --install artio-orchestra-agent deploy/helm/agent -f deploy/overlays/gke/agent-values.yaml
```
