# runtime_images — Artio Orchestra-provided local runtime images

Base images the `agent/drivers/local` drivers launch for artifact-pull / generic
runs. Project-owned images (`runtime_type: container`) don't need these.

Subfolders: python_runner, java_runner, spark_runner, sql_runner.

The Python, SQL and Java 21 runners implement HTTP(S)/mounted artifact
acquisition, non-root execution, and opaque standard environment passthrough.
The Python runner supports baked or acquired scripts; the Java runner supports
`java -jar` and classpath modes. Other runner directories remain design
contracts.

The Python and SQL runners run Python 3.13 from Debian 13, the same
interpreter as the Master and Agent images, on digest-pinned bases, and carry
no pip, setuptools or wheel. The SQL runner is distroless (no shell). The
Python runner keeps `/bin/sh`, because its entrypoint is a shell script and
`SHELL` jobs run in it. A job that needs third-party Python packages brings
its own image (`runtime_type: container`).

The Spark runner is a cluster-mode launcher on the same distroless Python
3.13 base as the SQL runner: no shell, JVM, Spark or pip. `spark-submit` runs
in a pod of the job's own Spark image, the image of its driver and executors.
