# deploy/overlays/eks

EKS values and External Secrets resources for AWS deployment.

- `master-values.yaml` binds the Master image to ECR, state to `gp3` EBS CSI,
	Airflow metadata to a secret-backed RDS for PostgreSQL connection, and the
	control pods to an IAM role through IRSA.
- `agent-values.yaml` configures separate IRSA roles for the Agent and Airflow
	Kubernetes runtime pods and registers an EKS target-environment reference.
- `secrets-manager.yaml` uses External Secrets Operator with IRSA to materialize
	Kafka, notification, and Airflow metadata Secrets from Secrets Manager. Apply
	only the `ExternalSecret` resources needed in each namespace.

Replace every `REPLACE_*` token before installation. The Airflow metadata secret
properties named `connection` are SQLAlchemy URLs for RDS PostgreSQL and must
require TLS, for example `?sslmode=require`. Kafka Secrets Manager objects are
JSON maps whose properties become Secret keys, including TLS files and any SASL
settings required by the chart contract.

Associate an IAM OIDC provider with the EKS cluster and create trust policies for
the exact namespace/name subjects of the Master, Agent, runtime, and External
Secrets service accounts. Grant ECR pull permissions to the worker-node role or
EKS pod identity used by kubelet. Grant S3 data-plane permissions only to runtime
roles; S3 is job artifact/object storage, while all Master state and the Agent
execution journal live in PostgreSQL (the `artio-orchestra-master-postgres` and
`artio-orchestra-agent-journal` Secrets). Install the EBS CSI driver and a
`gp3` StorageClass before deploying.

Install with the shared charts after applying the Secrets Manager resources:

```bash
helm upgrade --install artio-orchestra-master deploy/helm/master -f deploy/overlays/eks/master-values.yaml
helm upgrade --install artio-orchestra-agent deploy/helm/agent -f deploy/overlays/eks/agent-values.yaml
```
