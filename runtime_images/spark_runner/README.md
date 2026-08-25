# runtime_images/spark_runner

Apache Spark 3.5.6 cluster-mode launcher for Spark-on-Kubernetes jobs. Managed
Spark services such as Databricks use `agent/drivers/remote`, not this image.

Required environment:

- `RAAGA_SPARK_APPLICATION`: Python or JAR application URI. Supported schemes
	are `local:///` for code baked into the runtime image, `https://`, `http://`,
	`s3a://`, `gs://`, and `abfss://`. Mounted `file://` paths are intentionally
	rejected because a cluster-mode driver pod cannot see the submitter's volume.
- `RAAGA_SPARK_IMAGE`: driver/executor image containing Spark and any baked
	`local:///` application.

Optional environment:

- `RAAGA_SPARK_MAIN_CLASS`: required for JAR applications.
- `RAAGA_SPARK_MASTER`: defaults to the in-cluster Kubernetes API.
- `RAAGA_SPARK_NAMESPACE`: defaults to `default`.
- `RAAGA_SPARK_SERVICE_ACCOUNT`: defaults to `raaga-runtime`.
- `RAAGA_SPARK_NAME`: defaults to `raaga-spark-job`.
- `RAAGA_SPARK_CONF_JSON`: JSON object of additional Spark properties, such as
	driver/executor CPU, memory, dynamic allocation, packages, and cloud connector
	settings. Raaga-owned master, deploy mode, image, namespace, service-account,
	name, and identity properties cannot be overridden.

The launcher propagates `RAAGA_RUNTIME_IDENTITY_REF` and
`RAAGA_EXTRA_ATTRIBUTES_BASE64` to driver and executor processes, but does not
accept secret values in Spark configuration. Cloud storage must use workload
identity; HTTPS application URLs should be short-lived. Application arguments
follow the application URI unchanged.

The official image runs as UID/GID 185. Build from the repository root:

```bash
docker build -f runtime_images/spark_runner/Dockerfile -t raaga-spark-runner .
```
