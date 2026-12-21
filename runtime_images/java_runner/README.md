# runtime_images/java_runner

Java 17 image and entrypoint for local-pod JVM jobs.

The runtime is distroless Java 17 on Debian 13 (`gcr.io/distroless/java17-debian13:nonroot`,
pinned by digest): no shell, no package manager, no perl and no dpkg. The
entrypoint is `JavaRunner`, a small Java program compiled in the build stage.

The Agent passes the standard `artifact_ref` as `ARTIO_ORCHESTRA_ARTIFACT_REF`. The runner
downloads HTTP(S) references or copies mounted absolute, relative, and `file://`
paths to `ARTIO_ORCHESTRA_ARTIFACT_PATH` (default `/work/app.jar`). Redirects are
followed, except from HTTPS to HTTP; a non-2xx response fails the job with exit
status 1. Cloud object references must be mounted by the workload or exposed as
short-lived HTTPS URLs; the runner does not accept or resolve credentials. A
missing or unsupported reference exits with status 64.

By default it runs `java -jar app.jar <args>` in a child JVM. Set `ARTIO_ORCHESTRA_JAVA_MAIN_CLASS`
for classpath mode and optionally `ARTIO_ORCHESTRA_JAVA_CLASSPATH`; `JAVA_TOOL_OPTIONS`
remains the standard JVM option mechanism and reaches the job's JVM unchanged. The injected
`ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF` and opaque `ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64` variables
are inherited unchanged by the job's JVM. The runner exits with the job's exit status,
and passes a SIGTERM on to the job before it exits.

Behind an egress proxy, `HTTPS_PROXY` (or `https_proxy`, an `http://` CONNECT
proxy, credentials allowed) and `NO_PROXY` are mapped onto `https.proxyHost`,
`https.proxyPort` and `http.nonProxyHosts` for the runner's JVM and passed to
the job's JVM as `-D` options, unless those properties are already set (an
explicit `-D` or `JAVA_TOOL_OPTIONS` wins, and a disagreement is warned
about). Loopback, link-local/metadata (`169.254.*`, `metadata.google.internal`)
and the Kubernetes API (`KUBERNETES_SERVICE_HOST`) are always direct. The
runner prints one warning naming the proxy as `host:port`: the address the
proxy connects to cannot be checked, while TLS is still verified against the
destination. The proxy's credentials authenticate the runner's own download
only; they are never printed or put on the job's command line. The JVM has no
CIDR or port matching in `http.nonProxyHosts`: a `NO_PROXY` port is dropped
(that host is direct on every port), an IPv4 network on an octet boundary
becomes a wildcard (`10.0.0.0/8` is `10.*`), and other networks are named in
the warning. An `https://` proxy URL (TLS to the proxy) is not something the
JVM can use, so it is refused with the other malformed values (exit status 64,
naming the variable).

The image runs as UID/GID 10001 with a writable `/work` directory. Build with:

```bash
docker build -t artio-orchestra-java-runner runtime_images/java_runner
```
