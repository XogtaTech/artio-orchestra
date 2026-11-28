# libs/artio_orchestra_kafka — Kafka bus wrappers

Uniform producer/consumer layer over the real-time bus.

## What to build here
- Producer/consumer wrappers with schema-registry (de)serialization.
- **Topic naming** per project/tenant; partition-by-tenant helpers.
- Consumer-group config for at-least-once + horizontal scale.
- mTLS + SASL client config; ACL-scoped credentials from the delegated identity.
- Outbound-only connection posture (agents dial the on-prem broker).

Refs: artio-orchestra-kubernetes-deployment § Kafka, artio-orchestra-message-contract.
