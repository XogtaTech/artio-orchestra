# libs/artio_orchestra_core — domain models & contracts

The typed domain layer generated from `schemas/`.

## What to build here
- Generated model classes for envelope / ③ / ④ + (de)serialization.
- The stable-core vs `extra_attributes` split enforced in code (tail stays
  opaque bytes; never parsed here).
- Shared enums: `runtime_type`, `status`, trigger types, placement kinds.
- Validation of standard fields (not the tail).

Depends on: schemas. Used by: master, agent.
