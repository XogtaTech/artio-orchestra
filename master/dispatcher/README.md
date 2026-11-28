# master/dispatcher — produce ③ to Kafka

Turns a scheduler "go" into a `work.dispatch` event.

## What to build here
- Build the ③ payload (standard fields + forwarded `extra_attributes`).
- Resolve `target_environment_ref` → topic; produce to the target Child's
  per-project/tenant work topic.
- Attach the scoped runtime identity handle (via libs/artio_orchestra_identity).

Depends on: libs/artio_orchestra_kafka, libs/artio_orchestra_identity, registry.
