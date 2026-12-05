# deploy/overlays/aks

AKS values and External Secrets resources for Azure deployment.

- `master-values.yaml` binds the Master image to ACR, state to premium Azure
	Disk CSI, Airflow metadata to a secret-backed Azure Database for PostgreSQL
	connection, and the control pods to Azure Workload Identity.
- `agent-values.yaml` configures the Agent and Kubernetes runtime pods with
	separate managed identities and an AKS target-environment reference.
- `key-vault-secrets.yaml` uses External Secrets Operator with Workload Identity
	to materialize Kafka, notification, and Airflow metadata secrets from Key
	Vault. Apply only the `ExternalSecret` resources needed in each namespace.

Replace every `REPLACE_*` token before installation. The Airflow metadata Key
Vault values are SQLAlchemy URLs under the generated Secret key `connection` and
must use Azure PostgreSQL TLS, for example `?sslmode=require`. Kafka Key Vault
objects are JSON maps whose properties become Secret keys, including TLS files
and any SASL settings required by the chart contract.

Grant the AKS kubelet identity `AcrPull` on ACR. Create federated identity
credentials for the Master, Agent, runtime, and Key Vault service accounts using
their exact namespace/name subjects. Grant Blob data-plane roles to runtime
identities; Blob is job artifact/object storage, while all Master state and the Agent
execution journal live in PostgreSQL (the `artio-orchestra-master-postgres` and
`artio-orchestra-agent-journal` Secrets).

Install with the shared charts after applying the Key Vault resources:

```bash
helm upgrade --install artio-orchestra-master deploy/helm/master -f deploy/overlays/aks/master-values.yaml
helm upgrade --install artio-orchestra-agent deploy/helm/agent -f deploy/overlays/aks/agent-values.yaml
```
