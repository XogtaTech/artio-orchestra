# Governance handoff

Governance is disabled unless dispatch `extra_attributes` is a JSON object with
a `artio_orchestra_governance` object. The required fields are `dataset_id`,
`identity_audit_handle`, `component_version`, and `definition_version`.
`retention_class`, `classification`, `causation_id`, and `trace_id` are
optional. Remote executions additionally require credential-free absolute
`context_uri` and `evidence_uri` values.

Local jobs receive `--artio-orchestra-context <path> --evidence-out <path>` by default;
the option names may be overridden with `context_argument` and
`evidence_argument`. Managed clients pass a versioned URI descriptor through
their native payload or argument surface. Runtime wrappers are responsible for
writing context and a signed `{bundle, attestation}` envelope at the declared
evidence URI. The canonical evidence `correlation_id` is the dispatch message
ID, which is also the final outcome envelope correlation ID.

Applications using URI transport must inject an adapter with
`publish_json(path, uri)` into `AgentApplication` and an adapter with
`read_json(uri)` into `OutcomeConsumerApplication`. These adapters own cloud
SDK selection and workload credentials; credentials must not be embedded in
the governance URIs or dispatch metadata.

Governed evidence fails closed unless signing is configured. The Agent reads an
Ed25519 private PEM from `ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY`; its
`ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY_ID` defaults to `ARTIO_ORCHESTRA_AGENT_ID`. The Master reads
`ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS` as a JSON object mapping key IDs to mounted
public PEM paths. By default an outcome source must equal its attestation key
ID; rotations can use `ARTIO_ORCHESTRA_GOVERNANCE_SOURCE_KEYS`, a JSON object mapping
source IDs to trusted key IDs. Private key bytes never enter Kafka metadata.

Inline and URI bundles are verified before any governance write. Invalid
schema, fields, tenant/project/run linkage, correlation, signature, or missing
URI configuration raises a governance rejection and is sent to dead letters.
Resolver and database operational failures retain the normal durable retry
path. Local context, evidence, and spool directory are deleted after collection
or failed reporting so governed executions do not accumulate temporary files.
