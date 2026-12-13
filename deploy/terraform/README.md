# deploy/terraform — not provided

Artio Orchestra ships **no Terraform or other infrastructure-as-code**. This
directory holds only this note. The Helm charts in `deploy/helm/` install
Orchestra onto a cluster that already exists; everything around it is
provisioned by the deployment:

- **Dedicated cloud projects/accounts** (GCP project / Azure subscription / AWS
  account) that back Target Environments.
- Identity bindings (IRSA / Workload Identity / Azure AD WI) for the identity
  chain. `deploy/iam/` documents the trust-plane resources each provider needs;
  it is documentation, not code.
- Container registries and networking, including **private link / VPN** from
  cloud agents to the on-prem Kafka broker.
- The PostgreSQL server Orchestra keeps its state in, and the Kafka cluster
  when the Strimzi chart in `deploy/helm/kafka` is not used.
