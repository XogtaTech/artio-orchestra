import functools
import http.server
import os
import shutil
import subprocess
import threading
from pathlib import Path

import pytest


REPOSITORY_ROOT = Path(__file__).parents[2]
RUNNER_ROOT = REPOSITORY_ROOT / "runtime_images/java_runner"

JOB_SOURCE = """
public class Job {
    public static void main(String[] args) {
        for (String arg : args) System.out.println(arg);
        System.out.println("identity=" + System.getenv("ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF"));
        System.out.println("tail=" + System.getenv("ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64"));
        if (args.length > 0 && args[0].equals("--fail")) System.exit(7);
    }
}
"""

requires_jdk = pytest.mark.skipif(
    shutil.which("javac") is None or shutil.which("jar") is None,
    reason="the Java runner tests compile JavaRunner and need a JDK (javac and jar) on PATH",
)


def build_jars(build_root: Path) -> tuple[Path, Path]:
    """Compiles the runner and a sample job, each into its own jar."""
    runner_classes = build_root / "runner-classes"
    job_classes = build_root / "job-classes"
    subprocess.run(
        ["javac", "--release", "17", "-d", str(runner_classes), str(RUNNER_ROOT / "JavaRunner.java")],
        check=True,
    )
    (build_root / "Job.java").write_text(JOB_SOURCE, encoding="utf-8")
    subprocess.run(["javac", "--release", "17", "-d", str(job_classes), str(build_root / "Job.java")], check=True)
    runner_jar = build_root / "java-runner.jar"
    job_jar = build_root / "job.jar"
    subprocess.run(
        ["jar", "--create", "--file", str(runner_jar), "--main-class", "JavaRunner", "-C", str(runner_classes), "."],
        check=True,
    )
    subprocess.run(
        ["jar", "--create", "--file", str(job_jar), "--main-class", "Job", "-C", str(job_classes), "."],
        check=True,
    )
    return runner_jar, job_jar


@pytest.fixture(scope="module")
def jars(tmp_path_factory) -> tuple[Path, Path]:
    return build_jars(tmp_path_factory.mktemp("java-runner"))


def run_runner(runner_jar: Path, tmp_path: Path, artifact_ref: str, *arguments: str, **extra_environment: str):
    environment = {
        key: value
        for key, value in os.environ.items()
        if not key.startswith("ARTIO_ORCHESTRA_") and key != "JAVA_TOOL_OPTIONS"
    }
    environment.update(
        {
            "ARTIO_ORCHESTRA_ARTIFACT_REF": artifact_ref,
            "ARTIO_ORCHESTRA_ARTIFACT_PATH": str(tmp_path / "app.jar"),
            "ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF": "irsa:finance-runner",
            "ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64": "eyJkYXRlIjoiMjAyNi0wNy0yOSJ9",
            **extra_environment,
        }
    )
    return subprocess.run(
        ["java", "-jar", str(runner_jar), *arguments],
        capture_output=True,
        check=False,
        cwd=tmp_path,
        env=environment,
        text=True,
        timeout=120,
    )


@requires_jdk
def test_java_runner_copies_mounted_jar_and_preserves_standard_environment(jars, tmp_path) -> None:
    runner_jar, job_jar = jars

    completed = run_runner(runner_jar, tmp_path, str(job_jar), "--date", "2026-07-29")

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.splitlines() == [
        "--date",
        "2026-07-29",
        "identity=irsa:finance-runner",
        "tail=eyJkYXRlIjoiMjAyNi0wNy0yOSJ9",
    ]
    assert (tmp_path / "app.jar").read_bytes() == job_jar.read_bytes()


@requires_jdk
def test_java_runner_supports_classpath_main_class(jars, tmp_path) -> None:
    runner_jar, job_jar = jars

    completed = run_runner(
        runner_jar,
        tmp_path,
        "file://{}".format(job_jar),
        "--rebuild",
        ARTIO_ORCHESTRA_JAVA_MAIN_CLASS="Job",
        ARTIO_ORCHESTRA_JAVA_CLASSPATH="{}/*".format(tmp_path),
    )

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.splitlines()[0] == "--rebuild"


@requires_jdk
def test_java_runner_propagates_the_job_exit_status(jars, tmp_path) -> None:
    runner_jar, job_jar = jars

    completed = run_runner(runner_jar, tmp_path, str(job_jar), "--fail")

    assert completed.returncode == 7


@requires_jdk
def test_java_runner_downloads_http_artifact(jars, tmp_path) -> None:
    runner_jar, job_jar = jars
    served = tmp_path / "served"
    served.mkdir()
    shutil.copy(job_jar, served / "ledger.jar")
    handler = functools.partial(http.server.SimpleHTTPRequestHandler, directory=str(served))
    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    try:
        base = "http://127.0.0.1:{}".format(server.server_address[1])
        completed = run_runner(runner_jar, tmp_path, base + "/ledger.jar", "--downloaded")
        missing = run_runner(runner_jar, tmp_path, base + "/missing.jar")
    finally:
        server.shutdown()

    assert completed.returncode == 0, completed.stderr
    assert completed.stdout.splitlines()[0] == "--downloaded"
    assert missing.returncode == 1
    assert "HTTP 404" in missing.stderr


@requires_jdk
def test_java_runner_rejects_missing_or_unsupported_artifact(jars, tmp_path) -> None:
    runner_jar, _ = jars

    missing = run_runner(runner_jar, tmp_path, "")
    unsupported = run_runner(runner_jar, tmp_path, "s3://private-bucket/ledger.jar")

    assert (missing.returncode, missing.stderr.strip()) == (64, "ARTIO_ORCHESTRA_ARTIFACT_REF is required")
    assert unsupported.returncode == 64
    assert "unsupported ARTIO_ORCHESTRA_ARTIFACT_REF" in unsupported.stderr


def test_java_image_is_distroless_pinned_and_runs_as_non_root() -> None:
    dockerfile = (RUNNER_ROOT / "Dockerfile").read_text(encoding="utf-8")
    from_lines = [line for line in dockerfile.splitlines() if line.startswith("FROM ")]

    assert from_lines[0].startswith("FROM gcr.io/distroless/java17-debian13:nonroot@sha256:")
    assert all("@sha256:" in line for line in from_lines if line != "FROM runtime-base")
    assert from_lines[-1] == "FROM runtime-base"
    assert "apt-get" not in dockerfile
    assert "USER 10001:10001" in dockerfile
    assert '"-jar", "/opt/artio-orchestra/java-runner.jar"]' in dockerfile
    assert not (RUNNER_ROOT / "entrypoint.sh").exists()
