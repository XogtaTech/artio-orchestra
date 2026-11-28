import os
import subprocess
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
RUNNER_ROOT = REPOSITORY_ROOT / "runtime_images/python_runner"


def mock_python(tmp_path: Path) -> Path:
    executable = tmp_path / "python"
    executable.write_text(
        "#!/bin/sh\nprintf '%s\\n' \"$@\"\nprintf 'identity=%s\\n' \"$ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF\"\nprintf 'tail=%s\\n' \"$ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64\"\n",
        encoding="utf-8",
    )
    executable.chmod(0o755)
    return executable


def mock_curl(tmp_path: Path) -> Path:
    executable = tmp_path / "curl"
    executable.write_text(
        "#!/bin/sh\nwhile [ \"$1\" != \"--output\" ]; do shift; done\nshift\noutput=$1\nshift\nprintf 'downloaded:%s' \"$1\" > \"$output\"\n",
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


def test_python_runner_downloads_https_artifact(tmp_path) -> None:
    mock_curl(tmp_path)

    completed = run_entrypoint(
        tmp_path,
        "ledger.py",
        "https://artifacts.example/ledger.py",
    )

    assert completed.returncode == 0
    assert (tmp_path / "work/ledger.py").read_text(encoding="utf-8") == (
        "downloaded:https://artifacts.example/ledger.py"
    )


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

    assert "FROM python:3.12-slim-bookworm" in dockerfile
    assert "USER 10001:10001" in dockerfile
    assert 'ENTRYPOINT ["/usr/local/bin/artio-orchestra-python-runner"]' in dockerfile
    assert "apt-get install --yes --no-install-recommends ca-certificates curl" in dockerfile