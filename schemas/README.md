# schemas — source of truth for bus contracts

The **root of trust** for the whole platform. Master, agent, and UI all generate
code/types from here; nothing else defines the wire format. Encodes the
*standard envelope + `extra_attributes` tail* decided in the message contract,
including work dispatch, outcomes, and Child Airflow heartbeats.

## What to build here
- Avro **or** Protobuf definitions for every message on the Kafka bus.
- A single generated-types artifact published to `libs/artio_orchestra_core` (Python) and
  `ui/` (TypeScript) so both bind to identical fields.
- CI check: schema compile + backward/forward compatibility gate (see `registry/`).

Governance contracts currently cover governed datasets and immutable versions,
artifact references, operation evidence, and OCDS publication profiles. Their
subjects are registered under the `governance.*` prefix and remain independent
of the orchestration envelope so existing work/outcome consumers are not forced
through a breaking schema change.

## Rules
- Anything the platform must act on (scheduling, routing, UI, signals) is a
  **typed standard field** here — never buried in `extra_attributes`.
- `extra_attributes` is ONE opaque JSON string/bytes field inside the schema.

Refs: artio-orchestra-message-contract, artio-orchestra-scheduling-model, artio-orchestra-runtime-launch.
