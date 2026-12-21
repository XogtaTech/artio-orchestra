# runtime_images/spark_runner

Cluster-mode launcher for Spark-on-Kubernetes jobs. Managed Spark services such
as Databricks use `agent/drivers/remote`, not this image.

The runner validates the job's settings and builds its `spark-submit` command.
`spark-submit` then runs in a pod of the job's own Spark image
(`ARTIO_ORCHESTRA_SPARK_IMAGE`), the image the driver and executors run, so the
Spark that submits a job is the Spark that runs it. The runner:

1. creates that pod (`<name>-submit-xxxxx`, label
   `app.kubernetes.io/component=spark-submit`) through the Kubernetes API, with
   its own service account token and TLS verified against the cluster CA,
   always directly: `HTTPS_PROXY` is never used for the Kubernetes API, so the
   token never reaches a proxy;
2. streams its log, which includes Spark's application status;
3. exits with `spark-submit`'s status or, when that is 0, the driver's, once
   the driver has finished: a failed application fails the run, although
   `spark-submit` exits 0 for it, and a run is never reported a success while
   its driver runs. With `spark.kubernetes.submission.waitAppCompletion=false`
   `spark-submit` returns at submission and the runner then waits for the
   driver pod to reach a terminal state;
4. deletes the submit pod. A cancelled run (SIGTERM) also deletes the driver,
   and the executors go with it.

The run's credentials reach the driver and the executors. When the Agent has
given the run any of `ARTIO_REVEAL_TOKEN_FILE` (the vault workload token),
`ARTIO_ORCHESTRA_VAULT_CREDENTIALS_FILE`,
`ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_FILE`,
`ARTIO_ORCHESTRA_GCP_ACCESS_TOKEN_FILE`, `CLOUDSDK_AUTH_ACCESS_TOKEN_FILE`,
`ARTIO_ORCHESTRA_AZURE_ACCESS_TOKEN_FILE`, `AWS_SHARED_CREDENTIALS_FILE` or
`AWS_CONFIG_FILE`, the runner copies those files into a Secret for the run
(`<name>-<id>-credentials`, labelled with the submission), mounts it in the
driver and executor pods at `/var/run/secrets/artio-orchestra/run`, and sets
the same variables there to the mounted copies. It rewrites the Secret when
the Agent renews a file (checked every 30 s) and deletes it when the run ends,
cancelled or not. `ARTIO_ORCHESTRA_WORKLOAD_TOKEN_EXPIRES_AT`,
`ARTIO_ORCHESTRA_CLOUD_PROVIDER`, `ARTIO_ORCHESTRA_CLOUD_CREDENTIALS_EXPIRES_AT`,
`AWS_PROFILE`, `AWS_REGION` and `AWS_DEFAULT_REGION` are passed as values.
None of them can be set through `ARTIO_ORCHESTRA_SPARK_CONF_JSON`, and no
credential appears on the `spark-submit` command line. A credential file that
cannot be read fails the run (exit 64) before anything is created.

Behind an egress proxy, set `HTTPS_PROXY` (and `HTTP_PROXY` for http
destinations; an `http://` CONNECT proxy, credentials allowed) and `NO_PROXY`
on the runner. They are read by the estate's one proxy rule, artio-ingest's
`docs/PROXY.md` (the image carries `egressproxy.py`, the rule's module, beside
the runner; `tests/runtime/test_proxy_conformance_jvm.py` runs the shared
vectors through it). The runner hands them to the driver and the executors:

- as environment (`HTTPS_PROXY`, `https_proxy`, `HTTP_PROXY`, `http_proxy`,
  `NO_PROXY`, `no_proxy`), for Python and the cloud SDKs;
- as `-Dhttps.proxyHost`/`-Dhttps.proxyPort`, `-Dhttp.proxyHost`/`-Dhttp.proxyPort`
  (the port always written: 80 when the URL has none, never the JVM's 443) and
  `-Dhttp.nonProxyHosts` appended to `spark.driver.extraJavaOptions` and
  `spark.executor.extraJavaOptions`, for the JVM; the abfs connector uses these;
- as `spark.hadoop.fs.s3a.proxy.host`/`.port` and
  `spark.hadoop.fs.gs.proxy.address`, unless the connector's endpoint
  (`fs.s3a.endpoint`, `fs.gs.storage.root.url`, or the public default) is in
  `NO_PROXY`.

A setting the job makes itself in `ARTIO_ORCHESTRA_SPARK_CONF_JSON` wins: its
own `-Dhttps.proxyHost` or `-Dhttp.proxyHost`, `fs.s3a.proxy.*`, `fs.gs.proxy.*`, or a
`driverEnv`/`executorEnv`/`secretKeyRef` proxy variable is kept, with a
warning when it differs. Loopback, link-local/metadata and the Kubernetes API
(`kubernetes.default.svc` and `KUBERNETES_SERVICE_HOST`) are always added to
`NO_PROXY` and `http.nonProxyHosts`, so the driver's service-account calls
never reach the proxy; the `spark-submit` pod gets no proxy at all. The runner
prints one warning naming the proxy (`http://host:port`, credentials shown only
as `REDACTED`).

A proxy URL with credentials reaches the driver and executors only through the
run's Secret (`spark.kubernetes.{driver,executor}.secretKeyRef`); Spark
configuration, which the submit pod's spec shows, carries host and port only,
so the JVM and the s3a/gcs connectors get no proxy credentials. The JVM
reaches a proxy over `http://` only and `http.nonProxyHosts` has no CIDR or
port matching: an IPv4 network on an octet boundary becomes a wildcard, and an
entry it cannot express (a port, an IPv6 network, another IPv4 network) is
left out, so the JVM proxies it rather than sending other ports or addresses
direct, and named in a warning. The always-direct patterns also name the metadata and loopback
addresses as the JDK itself reads other spellings of them (`2852039166`,
`169.16689662`, `2130706433`, the NAT64 forms `[64:ff9b::a9fe:*` and
`[64:ff9b::169.254.*`, the full IPv6 form of `fd00:ec2::254`). Patterns
cannot name inet_aton's hex and octal spellings (`0xa9fea9fe`,
`0251.0376.0251.0376`) without also matching ordinary names; the JDK does not
read those as addresses, so the job's JVM proxies them where the rule would
go direct. A proxy variable that is not usable (malformed,
a scheme other than `http`, both spellings set and different, a malformed
`NO_PROXY` entry) fails the run with exit status 64, naming the variable.

The proxy credential is the job's own egress credential, and job code can
read it: the driver and executor containers get `HTTPS_PROXY` from the run's
Secret as environment, so anything the job runs (a UDF, a library, a
`spark.sql` call to an external function) can read the variable and use the
proxy as the job does. What keeps it out of reach of other things is where
it is not: it is never in Spark configuration, on the `spark-submit` command
line, in the submit pod's spec, in a log or in run evidence (which records
the proxy as `host:port`). Give each job the narrowest proxy account the
site's proxy can issue (scoped to the destinations that job needs) rather
than a shared one, since every job that holds it can use it.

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
  `pods`, and `get` on `pods/log`; when the run has credentials (a proxy URL
  with credentials included), also
  `create`, `update` and `delete` on `secrets`;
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
