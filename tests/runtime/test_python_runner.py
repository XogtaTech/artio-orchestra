import os
import re
import subprocess
import sys
import threading
from functools import partial
from http.server import SimpleHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
RUNNER_ROOT = REPOSITORY_ROOT / "runtime_images/python_runner"


def mock_python(tmp_path: Path) -> Path:
    # Job runs (`python <entrypoint> ...`) print their argv; the entrypoint's
    # own artifact download (`python -I -c ...`) runs on the real interpreter.
    executable = tmp_path / "python"
    executable.write_text(
        "#!/bin/sh\nif [ \"$1\" = \"-I\" ]; then exec \"{}\" \"$@\"; fi\nprintf '%s\\n' \"$@\"\nprintf 'identity=%s\\n' \"$ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF\"\nprintf 'tail=%s\\n' \"$ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64\"\n".format(
            sys.executable
        ),
        encoding="utf-8",
    )
    executable.chmod(0o755)
    return executable


def run_entrypoint(
    tmp_path: Path,
    entrypoint: str,
    artifact_ref: str = "",
    *arguments: str,
) -> subprocess.CompletedProcess[str]:
    mock_python(tmp_path)
    environment = {
        **os.environ,
        "PATH": "{}:{}".format(tmp_path, os.environ["PATH"]),
        "ARTIO_ORCHESTRA_PYTHON_ENTRYPOINT": entrypoint,
        "ARTIO_ORCHESTRA_ARTIFACT_REF": artifact_ref,
        "ARTIO_ORCHESTRA_WORK_DIR": str(tmp_path / "work"),
        "ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF": "irsa:finance-runner",
        "ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64": "eyJkYXRlIjoiMjAyNi0wNy0yOSJ9",
    }
    return subprocess.run(
        [str(RUNNER_ROOT / "entrypoint.sh"), *arguments],
        capture_output=True,
        check=False,
        cwd=tmp_path,
        env=environment,
        text=True,
    )


def test_python_runner_executes_baked_script_and_preserves_environment(tmp_path) -> None:
    completed = run_entrypoint(tmp_path, "/opt/jobs/ledger.py", "", "--rebuild")

    assert completed.returncode == 0
    assert completed.stdout.splitlines() == [
        "/opt/jobs/ledger.py",
        "--rebuild",
        "identity=irsa:finance-runner",
        "tail=eyJkYXRlIjoiMjAyNi0wNy0yOSJ9",
    ]


def test_python_runner_copies_mounted_artifact_under_work(tmp_path) -> None:
    source = tmp_path / "source.py"
    source.write_text("print('ledger')", encoding="utf-8")

    completed = run_entrypoint(tmp_path, "jobs/ledger.py", str(source), "--date", "2026-07-29")

    assert completed.returncode == 0
    assert completed.stdout.splitlines()[:3] == [
        str(tmp_path / "work/jobs/ledger.py"),
        "--date",
        "2026-07-29",
    ]
    assert (tmp_path / "work/jobs/ledger.py").read_text(encoding="utf-8") == (
        "print('ledger')"
    )


def test_python_runner_downloads_http_artifact_without_curl(tmp_path) -> None:
    served = tmp_path / "served"
    served.mkdir()
    (served / "ledger.py").write_text("print('downloaded')", encoding="utf-8")
    handler = partial(SimpleHTTPRequestHandler, directory=str(served))
    server = ThreadingHTTPServer(("127.0.0.1", 0), handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        url = "http://127.0.0.1:{}/ledger.py".format(server.server_address[1])
        completed = run_entrypoint(tmp_path, "jobs/ledger.py", url)
        missing = run_entrypoint(tmp_path, "jobs/absent.py", url.replace("ledger", "absent"))
    finally:
        server.shutdown()
        server.server_close()

    assert completed.returncode == 0, completed.stderr
    assert (tmp_path / "work/jobs/ledger.py").read_text(encoding="utf-8") == (
        "print('downloaded')"
    )
    # A failed download stops the run before the job starts.
    assert missing.returncode != 0
    assert "HTTPError" in missing.stderr


def test_python_runner_rejects_invalid_configuration(tmp_path) -> None:
    missing = run_entrypoint(tmp_path, "")
    unsupported = run_entrypoint(tmp_path, "ledger.py", "s3://private-bucket/ledger.py")
    traversal = run_entrypoint(tmp_path, "../ledger.py", str(tmp_path / "source.py"))

    assert (missing.returncode, missing.stderr.strip()) == (
        64,
        "ARTIO_ORCHESTRA_PYTHON_ENTRYPOINT is required",
    )
    assert unsupported.returncode == 64
    assert "unsupported ARTIO_ORCHESTRA_ARTIFACT_REF" in unsupported.stderr
    assert traversal.returncode == 64
    assert "must remain under /work" in traversal.stderr


def test_python_image_runs_as_non_root_with_exec_entrypoint() -> None:
    dockerfile = (RUNNER_ROOT / "Dockerfile").read_text(encoding="utf-8")
    entrypoint = (RUNNER_ROOT / "entrypoint.sh").read_text(encoding="utf-8")

    # Debian 13's own Python, digest-pinned: no pip, setuptools or wheel.
    assert re.search(r"^FROM debian:13-slim@sha256:[0-9a-f]{64}$", dockerfile, re.MULTILINE)
    assert "apt-get install --yes --no-install-recommends ca-certificates python3 python-is-python3" in dockerfile
    assert "pip install" not in dockerfile
    assert not re.search(r"^\s*curl\b", entrypoint, re.MULTILINE)
    assert "USER 10001:10001" in dockerfile
    assert 'ENTRYPOINT ["/usr/local/bin/artio-orchestra-python-runner"]' in dockerfile
