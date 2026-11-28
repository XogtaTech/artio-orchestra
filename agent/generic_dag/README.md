# agent/generic_dag — THE single generic DAG

The heart of "no DAG per job." ONE parametrized, attribute-driven DAG (at most one
per job_type family) — never a hand-written DAG per job.

## What to build here
- A dag-factory that maps EVERY standard launch/execution field to Airflow/K8s
  behavior: `runtime_type`→driver, `retries`/`timeout`/`priority`→run config,
  `runtime_identity_ref`→assumed identity, intra-run `dependencies`, resource pool.
- Inject `extra_attributes` **verbatim** into the job (env/args/mounted file).

## Invariant
- New `extra_attributes` key → zero change here.
- New standard field → update this ONE place once; every job gains it.

Refs: artio-orchestra-message-contract § The generic DAG.

## Implemented interpreter

`artio_orchestra_agent.generic_dag.GenericDagInterpreter` is the single schema interpreter.
It converts a resolved `WorkDispatch` into an immutable `ExecutionPlan` containing
every standard execution, dependency, guard, resource, action, placement, and
trigger-context field. `extra_attributes` remains opaque bytes.

The work consumer always executes through this interpreter and a driver registry
keyed by `runtime_type`; it no longer passes raw dispatches to drivers. The next
adapter maps this plan to Airflow task/operator arguments and Kubernetes pod
configuration without changing the plan or creating per-job DAGs.
