# schemas/heartbeat — Child Airflow liveness

`ChildHeartbeat` reports typed execution-plane metadata from each Child to the
Master over `artio-orchestra.{tenant}.child-heartbeats`. The project ID remains the Kafka
record key and must match the standard envelope.

The payload contains the Child reference, Airflow version, executor, triggerer
state, and generic DAG version. Agent identity and report time come from the
envelope. Credentials, URLs, and arbitrary extension data are never included.

Master stores only the newest report for each project/Child pair; out-of-order
records are acknowledged without moving the projection backward.