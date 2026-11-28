# agent/drivers/local — in-cluster (pod) drivers

Runtimes that execute as a **pod on the Child's K8s cluster** via
KubernetesPodOperator.

## Drivers to build
- `python` → `python <entrypoint> <args>`
- `jar` → `java -jar` / `-cp <MainClass>`
- `shell` → run command/args (Autosys `command` match)
- `spark` → spark-submit on-k8s
- `sql` → sql-runner against a connection
- `container` → the project's own image as-is

Uses runtime images from `runtime_images/`. Refs: artio-orchestra-runtime-launch § local mode.

For local artifact-pull images, the Airflow adapter passes `artifact_ref` as
`ARTIO_ORCHESTRA_ARTIFACT_REF`, not as an operator-specific argument. Runtime identity and
the opaque tail remain available as `ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF` and
`ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64`. The Java runner consumes this contract directly.
