import json
import shutil
import sys
from os import environ
from pathlib import Path
from typing import Any, Sequence
from urllib.parse import urlsplit
from urllib.request import urlopen

import psycopg

from artio_orchestra_secrets import MountedSecretStore


class ConfigurationError(ValueError):
    pass


def resolve_sql(entrypoint: str, artifact_ref: str, work_dir: Path) -> Path:
    if not entrypoint:
        raise ConfigurationError("ARTIO_ORCHESTRA_SQL_ENTRYPOINT is required")
    if not artifact_ref:
        path = Path(entrypoint)
        if not path.is_file():
            raise ConfigurationError("ARTIO_ORCHESTRA_SQL_ENTRYPOINT must be a file")
        return path

    relative = Path(entrypoint)
    if relative.is_absolute() or ".." in relative.parts:
        raise ConfigurationError(
            "artifact-backed ARTIO_ORCHESTRA_SQL_ENTRYPOINT must remain under /work"
        )
    destination = (work_dir / relative).resolve()
    try:
        destination.relative_to(work_dir.resolve())
    except ValueError as error:
        raise ConfigurationError(
            "artifact-backed ARTIO_ORCHESTRA_SQL_ENTRYPOINT must remain under /work"
        ) from error
    destination.parent.mkdir(parents=True, exist_ok=True)

    parsed = urlsplit(artifact_ref)
    if parsed.scheme in ("http", "https"):
        # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- the scheme is checked to be http or https on the line above; the URL is the artifact the job declares, and the destination is confined to /work
        with urlopen(artifact_ref) as response, destination.open("wb") as output:  # nosec B310 -- scheme checked to be http or https on the line above
            shutil.copyfileobj(response, output)
    elif parsed.scheme == "file":
        shutil.copyfile(parsed.path, destination)
    elif not parsed.scheme:
        shutil.copyfile(artifact_ref, destination)
    else:
        raise ConfigurationError("unsupported ARTIO_ORCHESTRA_ARTIFACT_REF")
    return destination


def execute(sql_path: Path, connection_ref: str, parameters: Sequence[str]) -> dict:
    if not connection_ref:
        raise ConfigurationError("ARTIO_ORCHESTRA_CONNECTION_REF is required")
    secrets_root = Path(environ.get("ARTIO_ORCHESTRA_SECRETS_ROOT", "/var/run/secrets/artio-orchestra"))
    connection_value = MountedSecretStore(secrets_root).get(connection_ref)
    sql = sql_path.read_text(encoding="utf-8")
    if not sql.strip():
        raise ConfigurationError("SQL entrypoint must not be empty")

    with psycopg.connect(connection_value.reveal_text()) as connection:
        with connection.cursor() as cursor:
            if parameters:
                cursor.execute(sql, tuple(parameters))
            else:
                cursor.execute(sql)
            row_count = _consume_rows(cursor) if cursor.description else max(cursor.rowcount, 0)
            return {
                "command_status": cursor.statusmessage or "",
                "row_count": row_count,
                "status": "succeeded",
            }


def _consume_rows(cursor: Any) -> int:
    row_count = 0
    while True:
        rows = cursor.fetchmany(1000)
        if not rows:
            return row_count
        row_count += len(rows)


def main(arguments: Sequence[str]) -> int:
    try:
        sql_path = resolve_sql(
            environ.get("ARTIO_ORCHESTRA_SQL_ENTRYPOINT", ""),
            environ.get("ARTIO_ORCHESTRA_ARTIFACT_REF", ""),
            Path(environ.get("ARTIO_ORCHESTRA_WORK_DIR", "/work")),
        )
        summary = execute(
            sql_path,
            environ.get("ARTIO_ORCHESTRA_CONNECTION_REF", ""),
            arguments,
        )
    except (ConfigurationError, FileNotFoundError, UnicodeDecodeError) as error:
        print(str(error), file=sys.stderr)
        return 64
    except Exception as error:
        print("SQL execution failed: {}".format(type(error).__name__), file=sys.stderr)
        return 1
    print(json.dumps(summary, sort_keys=True, separators=(",", ":")))
    return 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))