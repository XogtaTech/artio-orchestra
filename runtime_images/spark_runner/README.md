# runtime_images/spark_runner

Apache Spark 3.5.6 cluster-mode launcher for Spark-on-Kubernetes jobs. Managed
Spark services such as Databricks use `agent/drivers/remote`, not this image.

Required environment:

- `ARTIO_ORCHESTRA_SPARK_APPLICATION`: Python or JAR application URI. Supported schemes
	are `local:///` for code baked into the runtime image, `https://`, `http://`,
	`s3a://`, `gs://`, and `abfss://`. Mounted `file://` paths are intentionally
	rejected because a cluster-mode driver pod cannot see the submitter's volume.
- `ARTIO_ORCHESTRA_SPARK_IMAGE`: driver/executor image containing Spark and any baked
	`local:///` application.

Optional environment:

- `ARTIO_ORCHESTRA_SPARK_MAIN_CLASS`: required for JAR applications.
- `ARTIO_ORCHESTRA_SPARK_MASTER`: defaults to the in-cluster Kubernetes API.
- `ARTIO_ORCHESTRA_SPARK_NAMESPACE`: defaults to `default`.
- `ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT`: defaults to `artio-orchestra-runtime`.
- `ARTIO_ORCHESTRA_SPARK_NAME`: defaults to `artio-orchestra-spark-job`.
- `ARTIO_ORCHESTRA_SPARK_CONF_JSON`: JSON object of additional Spark properties, such as
	driver/executor CPU, memory, dynamic allocation, packages, and cloud connector
	settings. Artio Orchestra-owned master, deploy mode, image, namespace, service-account,
	name, and identity properties cannot be overridden.

The launcher propagates `ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF` and
`ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64` to driver and executor processes, but does not
accept secret values in Spark configuration. Cloud storage must use workload
identity; HTTPS application URLs should be short-lived. Application arguments
follow the application URI unchanged.

The official image runs as UID/GID 185. Build from the repository root:

```bash
docker build -f runtime_images/spark_runner/Dockerfile -t artio-orchestra-spark-runner .
```
