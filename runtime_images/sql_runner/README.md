# runtime_images/sql_runner

PostgreSQL execution runtime for local-pod SQL jobs.

Set `RAAGA_SQL_ENTRYPOINT` to a baked SQL file path. When
`RAAGA_ARTIFACT_REF` is present, the entrypoint must be relative to `/work`; the
runner downloads HTTP(S) references or copies mounted absolute, relative, and
`file://` paths there. Cloud object references must be mounted or exposed as a
short-lived HTTPS URL.

Set `RAAGA_CONNECTION_REF` to `secret://<name>/<key>` and mount External
Secrets Operator material below `RAAGA_SECRETS_ROOT` (default
`/var/run/secrets/raaga`). The runner reads the PostgreSQL connection string via
`raaga_secrets`; it never prints the connection, SQL text, parameters, or rows.
Launch arguments are passed as positional query parameters.

On success, stdout contains one JSON object with `status`, `row_count`, and
`command_status`. Query rows are consumed only to count them. Configuration
errors exit 64; database or execution failures exit 1 with only the exception
class in stderr.

The image runs as UID/GID 10001 with a writable `/work` directory. Build from
the repository root because the image includes `libs/raaga_secrets`:

```bash
docker build -f runtime_images/sql_runner/Dockerfile -t raaga-sql-runner .
```
