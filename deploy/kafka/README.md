# deploy/kafka — topics, ACLs, CRs

## What to build here
- Topic definitions for per-project work/control and per-tenant outcomes,
  heartbeats, and dead letters, including partitions and retention.
- Per-project control topics for typed Master-to-Agent cancellation commands.
- **Per-topic ACLs** derived from the delegated Child identity (a Child sees only
  its own topics). The Master writes control commands and each Agent can read
  only its project control topic and consumer group.
- Strimzi/Redpanda custom resources; mTLS + SASL config.

Terminal contract or topic-identity failures are published to the tenant
`artio-orchestra.<tenant>.dead-letter` topic before the source offset is acknowledged.
Agent and Master principals have write-only application ACLs; inspection and
replay require a separate operational principal.

Refs: artio-orchestra-kubernetes-deployment § connectivity/security.
