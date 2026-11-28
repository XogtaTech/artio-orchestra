# Job definition compatibility guarantee

Artio Orchestra job definitions are versioned data, not Python DAG code.

Artio Orchestra guarantees that a job definition accepted by a released major version remains readable by later major versions. New fields must be optional with stable defaults. Existing field meaning, enum values, and serialized names are not changed within the compatibility contract. Unknown runtime-specific data remains in the opaque `extra_attributes_base64` tail and is preserved byte for byte.

A definition can be rejected only when it was invalid under the version that first accepted it, references unavailable project resources, or requests a capability removed for a documented security reason. A migration must preserve job identity, launch behavior, dependencies, recovery policy, and opaque attributes.

`tests/fixtures/job-definition-v1.json` is the first historical contract fixture. The compatibility test submits it through the current API and verifies the persisted representation. Future major releases add fixtures; they do not replace this one.
