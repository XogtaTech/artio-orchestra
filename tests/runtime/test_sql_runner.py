import json
import os
import re
import subprocess
import sys
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
RUNNER_ROOT = REPOSITORY_ROOT / "runtime_images/sql_runner"


def install_fake_psycopg(tmp_path: Path) -> None:
    package = tmp_path / "psycopg"
    package.mkdir(exist_ok=True)
    (package / "__init__.py").write_text(
        """
import json
import os

class Cursor:
    description = (("account_id",),)
    rowcount = -1
    statusmessage = "SELECT 3"
    def __enter__(self): return self
    def __exit__(self, *args): return None
    def execute(self, sql, parameters=()):
        assert "select" in sql.lower()
        with open(os.environ["ARTIO_ORCHESTRA_TEST_CAPTURE"], "w") as capture:
            json.dump({"connection": os.environ["ARTIO_ORCHESTRA_TEST_CONNECTION"], "parameters": parameters}, capture)
        self.pages = [[(1,), (2,)], [(3,)], []]
    def fetchmany(self, size): return self.pages.pop(0)

class Connection:
    def __enter__(self): return self
    def __exit__(self, *args): return None
    def cursor(self): return Cursor()

def connect(value):
    assert value == os.environ["ARTIO_ORCHESTRA_TEST_CONNECTION"]
    return Connection()
""".strip(),
        encoding="utf-8",
    )


def run_runner(
    tmp_path: Path,
    entrypoint: str,
    artifact_ref: str = "",
    connection_ref: str = "secret://artio-orchestra-db/connection",
    *arguments: str,
) -> subprocess.CompletedProcess[str]:
    install_fake_psycopg(tmp_path)
    secret_dir = tmp_path / "secrets/artio-orchestra-db"
    secret_dir.mkdir(parents=True, exist_ok=True)
    connection = "postgresql://user:private@database/finance?sslmode=require"
    (secret_dir / "connection").write_text(connection, encoding="utf-8")
    environment = {
        **os.environ,
        "PYTHONPATH": "{}:{}:{}".format(
            tmp_path,
            REPOSITORY_ROOT / "libs/artio_orchestra_secrets/src",
            os.environ.get("PYTHONPATH", ""),
        ),
        "ARTIO_ORCHESTRA_SQL_ENTRYPOINT": entrypoint,
        "ARTIO_ORCHESTRA_ARTIFACT_REF": artifact_ref,
        "ARTIO_ORCHESTRA_CONNECTION_REF": connection_ref,
        "ARTIO_ORCHESTRA_SECRETS_ROOT": str(tmp_path / "secrets"),
        "ARTIO_ORCHESTRA_WORK_DIR": str(tmp_path / "work"),
        "ARTIO_ORCHESTRA_TEST_CAPTURE": str(tmp_path / "capture.json"),
        "ARTIO_ORCHESTRA_TEST_CONNECTION": connection,
    }
    return subprocess.run(
        [sys.executable, str(RUNNER_ROOT / "runner.py"), *arguments],
        capture_output=True,
        check=False,
        env=environment,
        text=True,
    )


def test_sql_runner_executes_baked_query_and_emits_summary(tmp_path: Path) -> None:
    query = tmp_path / "ledger.sql"
    query.write_text("select account_id from ledger where day = %s", encoding="utf-8")

    completed = run_runner(tmp_path, str(query), "", "secret://artio-orchestra-db/connection", "2026-07-29")

    assert completed.returncode == 0
    assert json.loads(completed.stdout) == {
        "command_status": "SELECT 3",
        "row_count": 3,
        "status": "succeeded",
    }
    capture = json.loads((tmp_path / "capture.json").read_text(encoding="utf-8"))
    assert capture["parameters"] == ["2026-07-29"]
    assert "private" not in completed.stdout
    assert "private" not in completed.stderr


def test_sql_runner_copies_mounted_artifact_under_work(tmp_path: Path) -> None:
    source = tmp_path / "source.sql"
    source.write_text("select account_id from ledger", encoding="utf-8")

    completed = run_runner(tmp_path, "jobs/ledger.sql", str(source))

    assert completed.returncode == 0
    assert (tmp_path / "work/jobs/ledger.sql").read_text(encoding="utf-8") == (
        "select account_id from ledger"
    )


def test_sql_runner_rejects_invalid_configuration(tmp_path: Path) -> None:
    missing = run_runner(tmp_path, "")
    traversal = run_runner(tmp_path, "../ledger.sql", str(tmp_path / "source.sql"))
    unsupported = run_runner(tmp_path, "ledger.sql", "s3://private/ledger.sql")

    assert (missing.returncode, missing.stderr.strip()) == (
        64,
        "ARTIO_ORCHESTRA_SQL_ENTRYPOINT is required",
    )
    assert traversal.returncode == 64
    assert "must remain under /work" in traversal.stderr
    assert unsupported.returncode == 64
    assert "unsupported ARTIO_ORCHESTRA_ARTIFACT_REF" in unsupported.stderr


def test_sql_image_is_distroless_without_installer_or_shell_entrypoint() -> None:
    dockerfile = (RUNNER_ROOT / "Dockerfile").read_text(encoding="utf-8")
    ignore = (RUNNER_ROOT / "Dockerfile.dockerignore").read_text(encoding="utf-8")

    # Every base is digest-pinned; the runtime is distroless Python 3.13.
    bases = re.findall(r"^FROM (\S+)", dockerfile, re.MULTILINE)
    assert all(re.search(r"@sha256:[0-9a-f]{64}$", base) for base in bases if base != "runtime-base")
    assert bases[0].startswith("gcr.io/distroless/python3-debian13:nonroot@")
    assert bases[-1] == "runtime-base"
    runtime = dockerfile[dockerfile.rindex("FROM runtime-base"):]
    assert "RUN " not in runtime
    # psycopg is installed in the build stage, then the installer is removed.
    assert '-c /src/constraints.txt "psycopg[binary]"' in dockerfile
    assert "pip uninstall --yes pip setuptools wheel" in dockerfile
    assert "USER 10001:10001" in dockerfile
    assert 'ENTRYPOINT ["/opt/artio-orchestra/venv/bin/python", "/opt/artio-orchestra/sql_runner.py"]' in dockerfile
    assert "libs/artio_orchestra_secrets/src/artio_orchestra_secrets" in dockerfile
    # The repository's .dockerignore admits only the service images' inputs;
    # this image's own context admits the runner.
    assert "!runtime_images/sql_runner/runner.py" in ignore
