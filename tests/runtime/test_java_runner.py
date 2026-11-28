import os
import subprocess
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
RUNNER_ROOT = REPOSITORY_ROOT / "runtime_images/java_runner"


def mock_java(tmp_path: Path) -> Path:
    executable = tmp_path / "java"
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


def run_entrypoint(tmp_path: Path, artifact_ref: str, *arguments: str, **extra_environment: str):
    mock_java(tmp_path)
    environment = {
        **os.environ,
        "PATH": "{}:{}".format(tmp_path, os.environ["PATH"]),
        "ARTIO_ORCHESTRA_ARTIFACT_REF": artifact_ref,
        "ARTIO_ORCHESTRA_ARTIFACT_PATH": str(tmp_path / "app.jar"),
        "ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF": "irsa:finance-runner",
        "ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64": "eyJkYXRlIjoiMjAyNi0wNy0yOSJ9",
        **extra_environment,
    }
    return subprocess.run(
        [str(RUNNER_ROOT / "entrypoint.sh"), *arguments],
        capture_output=True,
        check=False,
        env=environment,
        text=True,
    )


def test_java_runner_copies_mounted_jar_and_preserves_standard_environment(tmp_path) -> None:
    source = tmp_path / "ledger.jar"
    source.write_bytes(b"jar")

    completed = run_entrypoint(tmp_path, str(source), "--date", "2026-07-29")

    assert completed.returncode == 0
    assert completed.stdout.splitlines() == [
        "-jar",
        str(tmp_path / "app.jar"),
        "--date",
        "2026-07-29",
        "identity=irsa:finance-runner",
        "tail=eyJkYXRlIjoiMjAyNi0wNy0yOSJ9",
    ]
    assert (tmp_path / "app.jar").read_bytes() == b"jar"


def test_java_runner_supports_classpath_main_class(tmp_path) -> None:
    source = tmp_path / "ledger.jar"
    source.write_bytes(b"jar")

    completed = run_entrypoint(
        tmp_path,
        "file://{}".format(source),
        "--rebuild",
        ARTIO_ORCHESTRA_JAVA_MAIN_CLASS="com.xogta.Ledger",
        ARTIO_ORCHESTRA_JAVA_CLASSPATH="/opt/lib/*:{}".format(tmp_path / "app.jar"),
    )

    assert completed.returncode == 0
    assert completed.stdout.splitlines()[:4] == [
        "-cp",
        "/opt/lib/*:{}".format(tmp_path / "app.jar"),
        "com.xogta.Ledger",
        "--rebuild",
    ]


def test_java_runner_downloads_https_artifact(tmp_path) -> None:
    mock_curl(tmp_path)

    completed = run_entrypoint(tmp_path, "https://artifacts.example/ledger.jar")

    assert completed.returncode == 0
    assert (tmp_path / "app.jar").read_text(encoding="utf-8") == (
        "downloaded:https://artifacts.example/ledger.jar"
    )


def test_java_runner_rejects_missing_or_unsupported_artifact(tmp_path) -> None:
    missing = run_entrypoint(tmp_path, "")
    unsupported = run_entrypoint(tmp_path, "s3://private-bucket/ledger.jar")

    assert (missing.returncode, missing.stderr.strip()) == (64, "ARTIO_ORCHESTRA_ARTIFACT_REF is required")
    assert unsupported.returncode == 64
    assert "unsupported ARTIO_ORCHESTRA_ARTIFACT_REF" in unsupported.stderr


def test_java_image_runs_as_non_root_with_exec_entrypoint() -> None:
    dockerfile = (RUNNER_ROOT / "Dockerfile").read_text(encoding="utf-8")

    assert "FROM eclipse-temurin:21-jre-jammy" in dockerfile
    assert "USER 10001:10001" in dockerfile
    assert 'ENTRYPOINT ["/usr/local/bin/artio-orchestra-java-runner"]' in dockerfile
    assert "apt-get install --yes --no-install-recommends ca-certificates curl" in dockerfile