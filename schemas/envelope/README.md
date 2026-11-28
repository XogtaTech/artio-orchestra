# schemas/envelope — standard message envelope

Common header on every Kafka message, regardless of type.

## Fields
`message_id`, `correlation_id` (ties ④→③), `schema_version`, `message_type`
(`work.dispatch` | `outcome.final` | `outcome.progress` | `child.heartbeat`), `timestamp`,
`source`/`target`, `project_id`/`tenant_id` (partition key + scoping),
`extra_attributes` (opaque JSON tail).

## What to build here
- The envelope schema, versioned, with an explicit compatibility policy.
- Helpers for stamping/reading correlation + partition keys (used by
  `libs/artio_orchestra_kafka`).

Refs: artio-orchestra-message-contract § Standard envelope.
