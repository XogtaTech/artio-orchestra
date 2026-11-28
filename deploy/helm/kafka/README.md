# deploy/helm/kafka — Kafka bus

Portable Kafka: **Strimzi** operator (or **Redpanda**). Avoid locking to a single
cloud's managed Kafka at the API level so the same bus runs on-prem and in any cloud.
Broker placement (on-prem next to Master) is set here.

Refs: artio-orchestra-kubernetes-deployment § Kafka.

## Implemented chart

This chart deploys a three-or-more-node Strimzi Kafka cluster in KRaft mode next
to the on-prem Master. It creates durable tenant/project work topics, tenant
outcome and Child heartbeat topics, SCRAM users, and least-privilege ACLs. TLS is
mandatory on both listeners; the external listener is intended for
private-link/VPN ingress only.

Prerequisites:

- Strimzi operator and CRDs installed in the target cluster.
- A private DNS record for `kafka.external.bootstrapHost`.
- Network policy/firewall rules restricting port 9094 to approved agents.
- Client certificates and CA material mounted by External Secrets; no credentials
	belong in Helm values or Git.

Add tenants/projects in `values.yaml`, then render or install with Helm:

```bash
helm lint deploy/helm/kafka
helm template artio-orchestra-kafka deploy/helm/kafka --namespace artio-orchestra-kafka
helm upgrade --install artio-orchestra-kafka deploy/helm/kafka --namespace artio-orchestra-kafka --create-namespace
```
