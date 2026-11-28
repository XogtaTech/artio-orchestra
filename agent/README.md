# agent — Child / scheduler agent (execution plane)

Runs wherever the data/compute lives (on-prem, AKS, GKE, EKS). A Artio Orchestra Child **is**
the scheduler agent: it consumes dispatched work, evaluates *local* conditions,
runs the one generic DAG, launches typed runtimes, and reports outcomes.

Subpackages: `consumer`, `generic_dag`, `drivers`, `local_triggers`, `reporter`,
`airflow`.

The application publishes a typed Child Airflow heartbeat at startup and every
configured interval on the tenant heartbeat topic. Reports contain deployment
metadata only; work and outcome traffic remains on its existing Kafka topics.

Refs: artio-orchestra-scheduling-model § agent, artio-orchestra-runtime-launch.
