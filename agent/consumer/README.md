# agent/consumer — consume ③ work events

Entry point for work arriving from the Master.

## What to build here
- Outbound-initiated Kafka consumer on this agent's work topic(s).
- Deserialize ③ (libs/artio_orchestra_core), hand to the generic DAG factory.
- Backpressure and at-least-once handling with durable deduplication by
	`message_id`. The Agent execution journal preserves stable run IDs, completed
	messages, and managed-runtime handles on a retained volume. A restarted Agent
	resumes polling a recorded handle without resubmitting. Provider acceptance
	immediately before handle persistence still requires provider-native
	idempotency or deterministic reconciliation.

Malformed Avro and topic/project identity mismatches are terminal failures. The
consumer publishes the original bytes and redacted error metadata to the tenant
dead-letter topic before acknowledging the source record. Driver, credential,
storage, and reporting failures remain unacknowledged and retryable.

Depends on: libs/artio_orchestra_kafka, agent/generic_dag.

The Agent also consumes its project control topic. Typed cancellation commands
are accepted only for the local tenant, project, and Agent identity. For an
active managed execution, the consumer restores the durable provider handle,
invokes the driver's idempotent cancellation method, publishes a final
`CANCELLED` outcome, and completes the execution journal. Synchronous local
driver calls are not yet interruptible while they own the consumer thread.

## Runtime credentials

`WorkConsumer` accepts an optional `RuntimeCredentialSessionFactory`. A
`VaultFileCredentialSessionFactory` unwraps `vault-wrap:` handles only after
local conditions pass and resources are acquired. It writes credentials to a
private mode-`0600` JSON file, adds `ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE` to the copied
execution environment, and retains the same session across resumable polls.
Terminal completion and driver exceptions close the session, revoke the Vault
lease, delete the private directory, and release local resources.

File delivery supports direct `LOCAL_POD` execution only. It fails closed for
remote plans because managed-service clients need provider-specific credential
factories, and an Agent-local path is not visible inside a separate Airflow
worker pod. KubernetesPodOperator delivery requires a shared ephemeral volume or
sidecar integration before it can consume wrapped Vault credentials.
