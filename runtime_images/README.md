# runtime_images — Artio Orchestra-provided local runtime images

Base images the `agent/drivers/local` drivers launch for artifact-pull / generic
runs. Project-owned images (`runtime_type: container`) don't need these.

Subfolders: python_runner, java_runner, spark_runner, sql_runner.

The Python 3.12 and Java 21 runners implement HTTP(S)/mounted artifact
acquisition, non-root execution, and opaque standard environment passthrough.
The Python runner supports baked or acquired scripts; the Java runner supports
`java -jar` and classpath modes. Other runner directories remain design
contracts.
