# agent/drivers/remote — managed-service drivers

Submit-and-monitor drivers for managed compute in **dedicated cloud projects**.
The agent authenticates with the environment-scoped identity, submits, waits
(deferrable), collects ④.

## Supported runtimes

Managed Spark runtimes are `DATABRICKS`, `EMR`, `DATAPROC`, and
`AZURE_SYNAPSE`. Other remote runtimes are Lambda, Dataflow, Cloud Functions,
Glue, and Azure Functions. `SPARK` remains the Spark-on-Kubernetes local-pod
runtime; Dataflow and Azure Functions are not Spark services.

Provider Airflow target contracts use string-valued `target_ref` fields:

| Runtime | Required fields | Airflow operator |
| --- | --- | --- |
| `DATABRICKS` | `json` (JSON object) | `DatabricksSubmitRunOperator` |
| `EMR` | `job_flow_id` or `job_flow_name`, `steps` (JSON array) | `EmrAddStepsOperator` |
| `DATAPROC` | `region`, `job` (JSON object) | `DataprocSubmitJobOperator` |
| `AZURE_SYNAPSE` | `spark_pool`, `payload` (JSON object); optional `request_id_field` | `AzureSynapseRunSparkBatchOperator` |
| `LAMBDA` | `function_name`; optional `payload` | `LambdaInvokeFunctionOperator` |
| `GLUE` | `job_name`; optional `arguments` (JSON object of strings) | `GlueJobOperator` |
| `DATAFLOW` | `location`, `body` (Flex Template launch JSON); optional `project_id` | `DataflowStartFlexTemplateOperator` |
| `CLOUD_FUNCTION` | `location`, `function_id`; optional `project_id`, `input_data`, `request_id_field` | `CloudFunctionInvokeFunctionOperator` |
| `AZURE_FUNCTIONS` | `http_conn_id`, relative `endpoint`; optional `payload` (JSON object) | `HttpOperator` |

Databricks, EMR, and Dataproc use deferrable Airflow operators. The current
Synapse Spark operator is synchronous and cancellation-aware; Artio Orchestra does not
mark it deferrable.

For direct agent execution, `DatabricksManagedClient`, `EmrManagedClient`,
`DataprocManagedClient`, and `AzureSynapseManagedClient` adapt authenticated
provider SDK clients to `ManagedServiceClient`. EMR resolves `job_flow_name` to
one active cluster when an ID is not supplied. Dataproc accepts `project_id` in
the target or as an environment-level adapter constructor argument.

These adapters do not construct SDK clients or receive provider credentials.
The caller injects a client already authenticated through the target
environment's workload identity. Provider handles contain service identifiers
only; identity references and `extra_attributes` are not persisted in them.

`LambdaManagedClient` supports synchronous `RequestResponse` invocation so the
function result can be reported in the final outcome. It keeps the response body
in process memory under the AWS request ID; asynchronous `Event` invocation is
rejected because Lambda provides no result-polling handle for it. The Airflow
adapter applies the same restriction. When a request ID is present, Lambda also
receives it in the AWS `ClientContext.custom.artio_orchestra_request_id` field; the function
must enforce that value if duplicate invocation prevention is required.
`GlueManagedClient` maps Glue job-run
states and cancellation directly onto the shared remote lifecycle.

`GlueManagedClient` adds a reserved `--artio-orchestra-request-id` job argument and uses
Glue's `get_job_runs` lookup before submission when a request ID is available.
This closes the acceptance-to-handle-persistence duplicate window when the
tagged run remains in the provider's returned job-run page. The reserved
argument must not be supplied by callers.

`DataflowManagedClient` derives a provider-safe deterministic `jobName` from
the request ID and checks the regional Jobs API before launching a Flex
Template. This closes the same window when the provider lists the tagged job;
submissions without a request ID retain the caller-supplied job name.

`EmrManagedClient` derives a deterministic marker for every submitted step and
uses the cluster's `list_steps` response to reuse the complete marked step set
before calling `add_job_flow_steps`. Submissions without a request ID retain
the caller-supplied step names.

`DataflowManagedClient` accepts injected Flex Templates and Jobs clients. Its
`body` uses the same REST-style `launchParameter` shape as the Airflow operator;
the direct adapter normalizes schema fields such as `jobName` and
`containerSpecGcsPath` for generated Google clients while preserving arbitrary
pipeline parameter and label keys. `project_id` can come from the target or the
environment-level adapter constructor. Dataflow job states, drain completion,
failure, cancellation, and update requests map onto the shared lifecycle.

`CloudFunctionManagedClient` supports the synchronous callable Cloud Functions
v1 contract through an injected `call_function` client. It builds the fully
qualified function resource, caches `execution_id`, result, and error only until
the final outcome is fetched, and keeps input data out of the provider handle.
When `request_id_field` is supplied, the field path is added to the JSON
`input_data` without overwriting existing data. The function must enforce that
field for duplicate invocation prevention.
The matching Airflow operator is synchronous and is not marked deferrable.
Cancellation discards a cached result because the provider invocation has
already completed; durable or event-triggered functions require a separate
asynchronous execution contract.

`AzureFunctionManagedClient` supports synchronous HTTP-triggered Azure
Functions through an injected, authenticated HTTP client. The same target uses
an Airflow HTTP connection and relative endpoint with `HttpOperator`; connection
credentials remain outside the job definition. Query strings and fragments are
rejected so function keys cannot leak into `target_ref` or execution handles.
Cancellation discards the cached response because the HTTP invocation has
already completed. Durable Functions require a separate asynchronous contract.

`AzureSynapseManagedClient` accepts the same opt-in `request_id_field` contract
inside the JSON `payload`. The field path must address a new object property;
the Synapse service does not provide a native idempotency token, so the Spark
application must enforce it.

Refs: artio-orchestra-runtime-launch § remote mode.

## Implemented lifecycle

`ManagedServiceDriver` provides the shared submit/poll/fetch/cancel state machine
for Databricks, Lambda, Dataflow, Cloud Functions, EMR, Dataproc, Glue, Azure
Synapse, and Azure Functions.
Provider integrations implement the small `ManagedServiceClient` protocol and
remain outside orchestration logic. Managed Spark provider integrations are
implemented in `artio_orchestra_agent.managed_spark_clients`; AWS Lambda and Glue are in
`artio_orchestra_agent.managed_aws_clients`; Google Dataflow and synchronous Google Cloud
Functions are in `artio_orchestra_agent.managed_gcp_clients`; synchronous HTTP-triggered
Azure Functions are in `artio_orchestra_agent.managed_azure_clients`.

Every submission receives the immutable Artio Orchestra work `message_id` as its
`request_id`. Databricks binds it to `idempotency_token`, and Dataproc binds it
to the native `request_id`; repeating submission after provider acceptance but
before local handle persistence therefore resolves to the same provider
execution. Azure Functions receives the value as an `Idempotency-Key` HTTP
header, but the function or gateway must enforce that key for the same
guarantee. Glue tags and reconciles runs through `--artio-orchestra-request-id` and
`get_job_runs` when the provider retains that argument in its returned page.
Dataflow uses a deterministic provider job name and regional job lookup.
EMR uses deterministic step markers and cluster step lookup. Lambda carries the
identity in `ClientContext`; Cloud Functions and Azure Synapse can carry it in
an explicitly selected JSON field. Those three providers still do not enforce
the identity or expose a deterministic lookup in these adapters, so the narrow
acceptance-to-persistence crash window remains until the invoked workload or a
provider-side reconciler enforces the contract.

The agent retains the provider handle, Artio Orchestra run ID, start time, and local
resource lease while a job is pending. Kafka work remains unacknowledged and is
polled again without resubmission. Progress is emitted once; terminal status
fetches the result, publishes `outcome.final`, releases resources, and acknowledges
the work record.
