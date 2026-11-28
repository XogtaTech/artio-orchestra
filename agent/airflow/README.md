# agent/airflow — Child Airflow config

Per-environment execution Airflow instance config.

## What to build here
- Helm values (KubernetesExecutor + **triggerer** for deferrable remote drivers).
- Its own Postgres metadata DB (managed per cloud or in-cluster).
- Mounts for runtime images / driver registry.

Refs: artio-orchestra-kubernetes-deployment.

## Implemented adapter and deployment

`AirflowTaskAdapter` converts the single generic `ExecutionPlan` into an immutable
Airflow task specification. Local jobs map to KubernetesPodOperator settings;
managed-service jobs map to deferrable provider operator classes. Retries,
timeouts, priority, pools, concurrency, dependencies, guards, resources,
placement, identity handles, and the base64-encoded opaque tail all remain typed.

The Agent Helm chart wraps official Airflow chart `1.22.0` with
KubernetesExecutor and triggerer enabled. Concrete provider factories consume the
task specification inside the Airflow image; they remain isolated from the core
interpreter and require the matching provider packages.
