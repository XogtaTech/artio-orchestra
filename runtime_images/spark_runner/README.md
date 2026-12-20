# runtime_images/spark_runner

Cluster-mode launcher for Spark-on-Kubernetes jobs. Managed Spark services such
as Databricks use `agent/drivers/remote`, not this image.

The runner validates the job's settings and builds its `spark-submit` command.
`spark-submit` then runs in a pod of the job's own Spark image
(`ARTIO_ORCHESTRA_SPARK_IMAGE`), the image the driver and executors run, so the
Spark that submits a job is the Spark that runs it. The runner:

1. creates that pod (`<name>-submit-xxxxx`, label
   `app.kubernetes.io/component=spark-submit`) through the Kubernetes API, with
   its own service account token and TLS verified against the cluster CA;
2. streams its log, which includes Spark's application status;
3. exits with `spark-submit`'s status or, when that is 0, the driver's: a
   failed application fails the run, although `spark-submit` exits 0 for it.
   With `spark.kubernetes.submission.waitAppCompletion=false` the run ends at
   submission and succeeds while the driver runs;
4. deletes the submit pod. A cancelled run (SIGTERM) also deletes the driver,
   and the executors go with it.

A submit pod that cannot start (`ErrImagePull`, `ImagePullBackOff`,
`InvalidImageName`, `CreateContainerConfigError`) fails the run at once.

Required environment:

- `ARTIO_ORCHESTRA_SPARK_APPLICATION`: Python or JAR application URI. Supported schemes
	are `local:///` for code baked into the runtime image, `https://`, `http://`,
	`s3a://`, `gs://`, and `abfss://`. Mounted `file://` paths are intentionally
	rejected because a cluster-mode driver pod cannot see the submitter's volume.
- `ARTIO_ORCHESTRA_SPARK_IMAGE`: driver/executor image containing Spark and any baked
	`local:///` application. `spark-submit` runs in it too.

Optional environment:

- `ARTIO_ORCHESTRA_SPARK_MAIN_CLASS`: required for JAR applications.
- `ARTIO_ORCHESTRA_SPARK_MASTER`: defaults to the in-cluster Kubernetes API.
- `ARTIO_ORCHESTRA_SPARK_NAMESPACE`: defaults to `default`. The submit pod and the
	driver run here.
- `ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT`: defaults to `artio-orchestra-runtime`. The
	submit pod and the driver run as this account.
- `ARTIO_ORCHESTRA_SPARK_NAME`: defaults to `artio-orchestra-spark-job`.
- `ARTIO_ORCHESTRA_SPARK_SUBMIT_BIN`: absolute path of `spark-submit` in the job's
	image; defaults to `/opt/spark/bin/spark-submit`, as in Apache's images.
- `ARTIO_ORCHESTRA_SPARK_CONF_JSON`: JSON object of additional Spark properties, such as
	driver/executor CPU, memory, dynamic allocation, packages, and cloud connector
	settings. Artio Orchestra-owned master, deploy mode, image, namespace, service-account,
	name, submission label and identity properties cannot be overridden.

Kubernetes permissions, in the Spark namespace:

- the runner pod's service account: `create`, `get`, `list` and `delete` on
  `pods`, and `get` on `pods/log`;
- `ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT`: what `spark-submit` and the driver
  need, as in Spark's Kubernetes guide (`pods`, `services`, `configmaps` and,
  if used, `persistentvolumeclaims`).

The launcher propagates `ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF` and
`ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64` to driver and executor processes, but does not
accept secret values in Spark configuration. Cloud storage must use workload
identity; HTTPS application URLs should be short-lived. Application arguments
follow the application URI unchanged.

The image is distroless Python 3.13 (Debian 13), the base of the Master, Agent
and SQL runner images, pinned by digest: no shell, no JVM, no Spark and no pip.
The runner uses the standard library only. It runs as UID/GID 10001. Build from
the repository root (`Dockerfile.dockerignore` sets this image's build
context):

```bash
docker build -f runtime_images/spark_runner/Dockerfile -t artio-orchestra-spark-runner .
```
