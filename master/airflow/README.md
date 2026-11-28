# master/airflow — Master Airflow config

Deployment config/values for the control-plane Airflow instance.

## What to build here
- Helm values for the Master Airflow (KubernetesExecutor).
- Its own **Postgres metadata DB** (in-cluster / on-prem-managed).
- Wiring to scheduler/dispatcher components.

Note: Postgres here is Airflow metadata only — NOT the comms bus (that's Kafka).
Refs: artio-orchestra-kubernetes-deployment.
