# runtime_images/java_runner

Java 21 JRE image and entrypoint for local-pod JVM jobs.

The Agent passes the standard `artifact_ref` as `ARTIO_ORCHESTRA_ARTIFACT_REF`. The runner
downloads HTTP(S) references or copies mounted absolute, relative, and `file://`
paths to `ARTIO_ORCHESTRA_ARTIFACT_PATH` (default `/work/app.jar`). Cloud object references
must be mounted by the workload or exposed as short-lived HTTPS URLs; the runner
does not accept or resolve credentials.

By default it executes `java -jar app.jar <args>`. Set `ARTIO_ORCHESTRA_JAVA_MAIN_CLASS`
for classpath mode and optionally `ARTIO_ORCHESTRA_JAVA_CLASSPATH`; `JAVA_TOOL_OPTIONS`
remains the standard JVM option mechanism. The injected
`ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF` and opaque `ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64` variables
are inherited unchanged by the JVM process.

The image runs as UID/GID 10001 with a writable `/work` directory. Build with:

```bash
docker build -t artio-orchestra-java-runner runtime_images/java_runner
```
