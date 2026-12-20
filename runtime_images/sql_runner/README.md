# runtime_images/sql_runner

PostgreSQL execution runtime for local-pod SQL jobs.

Set `ARTIO_ORCHESTRA_SQL_ENTRYPOINT` to a baked SQL file path. When
`ARTIO_ORCHESTRA_ARTIFACT_REF` is present, the entrypoint must be relative to `/work`; the
runner downloads HTTP(S) references or copies mounted absolute, relative, and
`file://` paths there. Cloud object references must be mounted or exposed as a
short-lived HTTPS URL.

Set `ARTIO_ORCHESTRA_CONNECTION_REF` to `secret://<name>/<key>` and mount External
Secrets Operator material below `ARTIO_ORCHESTRA_SECRETS_ROOT` (default
`/var/run/secrets/artio-orchestra`). The runner reads the PostgreSQL connection string via
`artio_orchestra_secrets`; it never prints the connection, SQL text, parameters, or rows.
Launch arguments are passed as positional query parameters.

On success, stdout contains one JSON object with `status`, `row_count`, and
`command_status`. Query rows are consumed only to count them. Configuration
errors exit 64; database or execution failures exit 1 with only the exception
class in stderr.

The image is distroless Python 3.13 (Debian 13), pinned by digest: no shell,
no package manager, and no pip, setuptools or wheel. A multi-stage build
installs `psycopg[binary]` (pinned by `constraints.txt`) into
`/opt/artio-orchestra/venv` and removes the installer before the runtime
stage. The entrypoint is the argv
`["/opt/artio-orchestra/venv/bin/python", "/opt/artio-orchestra/sql_runner.py"]`;
`python` on PATH is that environment's interpreter.

The image runs as UID/GID 10001 with a writable `/work` directory. Build from
the repository root because the image includes `libs/artio_orchestra_secrets`;
`Dockerfile.dockerignore` beside the Dockerfile sets this image's build
context, since the repository's `.dockerignore` admits only the Master and
Agent inputs:

```bash
docker build -f runtime_images/sql_runner/Dockerfile -t artio-orchestra-sql-runner .
```
