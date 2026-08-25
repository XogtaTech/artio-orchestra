# deploy/terraform — cloud IaC

Provision the *where* and the *who*.

## What to build here
- **Dedicated cloud projects/accounts** (GCP project / Azure subscription / AWS
  account) that back Target Environments.
- Identity bindings (IRSA / Workload Identity / Azure AD WI) for the ② chain.
- Container registries, networking — including **private link / VPN** from cloud
  agents to the on-prem Kafka broker.
