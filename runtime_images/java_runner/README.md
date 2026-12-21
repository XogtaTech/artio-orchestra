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

Behind an egress proxy, `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` (each
upper case first; an `http://` proxy URL, credentials allowed) are read by the
estate's one proxy rule, artio-ingest's `docs/PROXY.md`, which the runner's
`ProxyRule` passes case for case (`tests/runtime/test_proxy_conformance_jvm.py`
runs `docs/proxy-conformance.json` through it). The runner's own download
follows the rule exactly. The job's JVM gets `-Dhttps.proxyHost`/`-Dhttps.proxyPort`,
`-Dhttp.proxyHost`/`-Dhttp.proxyPort` (the port always written: a proxy URL
without one means 80, not the JVM's `https.proxyPort` default of 443) and
`-Dhttp.nonProxyHosts`, unless it sets those itself (an explicit `-D` or
`JAVA_TOOL_OPTIONS` wins, and a disagreement is warned about). Loopback,
link-local/metadata (`169.254.*`, `fe80::/10`, `fd00:ec2::254`,
`fd00:ec2::23`, `metadata.google.internal`) and the Kubernetes API
(`KUBERNETES_SERVICE_HOST`, `kubernetes.default`, `kubernetes.default.svc` and
the names under it) are always direct. The runner prints one warning naming
the proxy (`http://host:port`, credentials shown only as `REDACTED`): the
address the proxy connects to cannot be checked, while TLS is still verified
against the destination. The proxy's credentials authenticate the runner's own
download only; they are never printed or put on the job's command line.

`http.nonProxyHosts` matches host names with `*` wildcards only. A name entry
maps exactly (`.example.com` to `*.example.com` only, never the bare name), an
IPv4 network on an octet boundary becomes a wildcard (`10.0.0.0/8` is `10.*`,
which also matches a host name whose first label is `10`), and an address is
listed in its IPv4-mapped form too. An entry the JVM cannot express (one with
a port, an IPv6 network, an IPv4 network off an octet boundary) is left out,
so the job's JVM proxies it rather than sending other ports or addresses
direct, and the warning names it. The always-direct patterns also name the metadata and loopback
addresses as the JDK itself reads other spellings of them (`2852039166`,
`169.16689662`, `2130706433`, the NAT64 forms `[64:ff9b::a9fe:*` and
`[64:ff9b::169.254.*`, the full IPv6 form of `fd00:ec2::254`). Patterns
cannot name inet_aton's hex and octal spellings (`0xa9fea9fe`,
`0251.0376.0251.0376`) without also matching ordinary names; the JDK does not
read those as addresses, so the job's JVM proxies them where the rule would
go direct. A proxy scheme other than `http` (an
`https://` or `socks5://` proxy) is refused at startup with the other unusable
values (exit status 64, naming the variable), even when no destination would
use it.

The image runs as UID/GID 10001 with a writable `/work` directory. Build with:

```bash
docker build -t artio-orchestra-java-runner runtime_images/java_runner
```
