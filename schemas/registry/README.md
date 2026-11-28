# schemas/registry — schema-registry config & policy

Config and governance for the running schema registry (Confluent / Apicurio).

## What to build here
- Registry connection + subject naming per topic.
- **Compatibility policy = backward/forward** so producers and consumers across
  every cluster evolve independently.
- The **graduation-path** procedure: promoting a hot `extra_attributes` key into
  a typed standard field via a compatible change (updates schema + generic DAG +
  UI in lockstep).

Refs: artio-orchestra-message-contract § Schema management.
