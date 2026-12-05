# deploy/overlays/onprem

On-prem values and External Secrets resources for the Master hub and local
execution planes.

- `master-values.yaml` binds the Master image to a private registry, state to a
	configurable ReadWriteOnce StorageClass, Airflow metadata to a secret-backed
	PostgreSQL connection, and control pods to a dedicated Kubernetes service
	account.
- `agent-values.yaml` configures separate service accounts for the Agent and
	Airflow Kubernetes runtime pods and registers an on-prem target-environment
	reference.
- `vault-secrets.yaml` uses External Secrets Operator with Vault Kubernetes auth
	to materialize Kafka, notification, and Airflow metadata Secrets. Apply only
	the `ExternalSecret` resources needed in each namespace.

External Secrets covers long-lived platform configuration only. Per-run dynamic
credentials use `artio_orchestra_identity.VaultIdentityProvider` response wrapping instead:
the Master-side composition root authenticates an injected Vault client, and
the Agent or runtime boundary uses `VaultCredentialResolver` to unwrap the
single-use handle. Do not put the Master Vault token or unwrapped credentials in
Helm values, environment registry records, Kafka messages, or job outcomes.

Replace every `REPLACE_*` token before installation. The Airflow metadata Vault
values named `connection` are SQLAlchemy URLs for an in-cluster or managed
PostgreSQL service and must require TLS, for example `?sslmode=require`. Kafka
Vault secrets are maps whose properties become Secret keys, including TLS files
and SASL settings required by the chart contract.

Configure the Vault Kubernetes auth mount and bind each Vault role to the exact
namespace/name of its Kubernetes service account. The `artio-orchestra-vault-secrets` role
needs read access only to the five paths referenced by `vault-secrets.yaml`;
Master, Agent, and runtime roles should receive separate least-privilege
policies. Configure private-registry pull authentication on cluster nodes or the
service accounts without storing registry credentials in these values.

Grant the Master identity `read` only on approved dynamic credential endpoints
such as `database/creds/<role>`. Bind each `vault:<path>` reference through Artio Orchestra's
environment identity grants. Configure wrapper TTLs at or below the requested
Artio Orchestra lease TTL. Runtime policy must permit response unwrap and the resulting
lease's renew/revoke operations; revocation belongs in the execution cleanup
path. Kafka TLS and per-project/per-agent ACLs are mandatory because a wrapping
handle is a short-lived bearer value until it is consumed.

Grant MinIO data-plane permissions only to runtime identities;
MinIO is job artifact/object storage, while all Master state lives in
PostgreSQL (the `artio-orchestra-master-postgres` Secret). The Agent keeps its
execution journal in PostgreSQL too (`artio-orchestra-agent-journal`) and
uses a ReadWriteOnce volume only for job logs. Provision PostgreSQL, Kafka,
Vault, MinIO, and the RWO StorageClass before deploying.

Install with the shared charts after applying the Vault resources:

```bash
helm upgrade --install artio-orchestra-master deploy/helm/master -f deploy/overlays/onprem/master-values.yaml
helm upgrade --install artio-orchestra-agent deploy/helm/agent -f deploy/overlays/onprem/agent-values.yaml
```
