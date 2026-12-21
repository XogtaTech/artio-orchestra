import functools
import http.server
import os
import shutil
import subprocess
import threading
from pathlib import Path

import pytest

from tests.egress_proxy_support import (
    PROXY_SECRET,
    PROXY_USER,
    PROXY_VARIABLES,
    connect_proxy,
    https_destination,
    make_pki,
    port,
    proxy_url,
)

REPOSITORY_ROOT = Path(__file__).parents[2]
RUNNER_ROOT = REPOSITORY_ROOT / "runtime_images/java_runner"

JOB_SOURCE = """
public class Job {
    public static void main(String[] args) {
        for (String arg : args) System.out.println(arg);
        System.out.println("identity=" + System.getenv("ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF"));
        System.out.println("tail=" + System.getenv("ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64"));
        if (System.getProperty("https.proxyHost") != null) {
            System.out.println("proxy=" + System.getProperty("https.proxyHost") + ":"
                    + System.getProperty("https.proxyPort") + " nonProxyHosts=" + System.getProperty("http.nonProxyHosts"));
        }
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
        if not key.startswith("ARTIO_ORCHESTRA_") and key not in ("JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS")
        and key not in PROXY_VARIABLES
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


# -- egress proxy -----------------------------------------------------------------------

ARTIFACTS = "artifacts.artio.test"


def _trust_store(tmp_path: Path, ca: str) -> str:
    store = tmp_path / "trust.p12"
    subprocess.run(
        ["keytool", "-importcert", "-noprompt", "-alias", "artio-test-ca", "-file", ca,
         "-keystore", str(store), "-storetype", "PKCS12", "-storepass", "changeit"],
        check=True, capture_output=True,
    )
    return "-Djavax.net.ssl.trustStore={} -Djavax.net.ssl.trustStorePassword=changeit".format(store)


@requires_jdk
def test_java_runner_fetches_through_the_https_proxy_and_hands_it_to_the_job(jars, tmp_path) -> None:
    # The artifact's name resolves nowhere but through the proxy, and TLS is
    # verified against that name with the test CA.
    runner_jar, job_jar = jars
    pki = make_pki(tmp_path, [ARTIFACTS])
    artifact = https_destination(pki, body=job_jar.read_bytes())
    proxy = connect_proxy()
    try:
        completed = run_runner(
            runner_jar, tmp_path, "https://{}:{}/ledger.jar".format(ARTIFACTS, port(artifact)), "--proxied",
            HTTPS_PROXY=proxy_url(proxy),
            NO_PROXY="internal.example.test,10.0.0.0/8",
            JAVA_TOOL_OPTIONS=_trust_store(tmp_path, pki["ca"]),
        )
    finally:
        proxy.shutdown()
        artifact.shutdown()

    assert completed.returncode == 0, completed.stderr
    assert [tunnel[1] for tunnel in proxy.tunnels] == ["{}:{}".format(ARTIFACTS, port(artifact))]
    lines = completed.stdout.splitlines()
    assert lines[0] == "--proxied"
    proxied = [line for line in lines if line.startswith("proxy=")]
    assert proxied and proxied[0].startswith("proxy=127.0.0.1:{} nonProxyHosts=".format(port(proxy)))
    for always_direct in ("localhost", "127.*", "169.254.*", "[fe8*", "[fd00:ec2::23]", "metadata.google.internal",
                          "kubernetes.default.svc.*", "internal.example.test", "*.internal.example.test", "10.*"):
        assert always_direct in proxied[0].split("nonProxyHosts=", 1)[1].split("|")
    assert "EGRESS PROXY IN USE" in completed.stderr
    assert "http://REDACTED@127.0.0.1:{}".format(port(proxy)) in completed.stderr
    assert "cannot be checked by Orchestra" in completed.stderr
    for secret in (PROXY_SECRET, PROXY_USER):
        assert secret not in completed.stderr
        assert secret not in completed.stdout


@requires_jdk
def test_java_runner_no_proxy_bypasses_the_proxy(jars, tmp_path) -> None:
    runner_jar, _ = jars
    proxy = connect_proxy()
    try:
        completed = run_runner(
            runner_jar, tmp_path, "https://{}:9/ledger.jar".format(ARTIFACTS),
            HTTPS_PROXY=proxy_url(proxy), NO_PROXY="artio.test",
        )
    finally:
        proxy.shutdown()
    # Direct: the name resolves nowhere, so the fetch fails without the proxy asked.
    assert completed.returncode == 1
    assert proxy.tunnels == []


@requires_jdk
@pytest.mark.parametrize("value", [
    "socks5://{}:{}@proxy.example.test:1080".format(PROXY_USER, PROXY_SECRET),
    "{}:{}@proxy.example.test:notaport".format(PROXY_USER, PROXY_SECRET),
    "http://{}:{}@proxy.example.test:3128/path".format(PROXY_USER, PROXY_SECRET),
    "https://{}:{}@proxy.example.test:3128".format(PROXY_USER, PROXY_SECRET),
])
def test_java_runner_refuses_a_malformed_proxy_naming_the_variable(jars, tmp_path, value) -> None:
    runner_jar, job_jar = jars
    completed = run_runner(runner_jar, tmp_path, str(job_jar), https_proxy=value)
    assert completed.returncode == 64
    assert "https_proxy" in completed.stderr
    assert PROXY_SECRET not in completed.stderr


@requires_jdk
def test_java_runner_explicit_proxy_properties_win_and_are_warned_about(jars, tmp_path) -> None:
    runner_jar, job_jar = jars
    completed = run_runner(
        runner_jar, tmp_path, str(job_jar),
        HTTPS_PROXY="http://proxy.example.test:3128",
        JAVA_TOOL_OPTIONS="-Dhttps.proxyHost=explicit.example.test -Dhttps.proxyPort=8080",
    )
    assert completed.returncode == 0, completed.stderr
    assert "differ from HTTPS_PROXY (http://proxy.example.test:3128)" in completed.stderr
    # The job's JVM gets the explicit properties (JAVA_TOOL_OPTIONS), not the variable's.
    assert any(line.startswith("proxy=explicit.example.test:8080") for line in completed.stdout.splitlines())
