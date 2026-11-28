import json
import os
import subprocess
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
RUNNER_ROOT = REPOSITORY_ROOT / "runtime_images/spark_runner"


def mock_spark_submit(tmp_path: Path) -> Path:
    executable = tmp_path / "spark-submit"
    executable.write_text("#!/bin/sh\nprintf '%s\\n' \"$@\"\n", encoding="utf-8")
    executable.chmod(0o755)
    return executable


def run_entrypoint(
    tmp_path: Path,
    application: str,
    *arguments: str,
    **extra_environment: str,
) -> subprocess.CompletedProcess[str]:
    environment = {
        **os.environ,
        "ARTIO_ORCHESTRA_SPARK_APPLICATION": application,
        "ARTIO_ORCHESTRA_SPARK_IMAGE": "registry.example/spark-ledger:latest",
        "ARTIO_ORCHESTRA_SPARK_RUNNER_PATH": str(RUNNER_ROOT / "runner.py"),
        "ARTIO_ORCHESTRA_SPARK_SUBMIT_BIN": str(mock_spark_submit(tmp_path)),
        "ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF": "irsa:finance-spark",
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


def test_python_application_builds_protected_cluster_command(tmp_path: Path) -> None:
    completed = run_entrypoint(
        tmp_path,
        "s3a://artifacts/jobs/ledger.py",
        "--date",
        "2026-07-29",
        ARTIO_ORCHESTRA_SPARK_NAMESPACE="finance",
        ARTIO_ORCHESTRA_SPARK_SERVICE_ACCOUNT="finance-spark",
        ARTIO_ORCHESTRA_SPARK_CONF_JSON=json.dumps(
            {"spark.executor.instances": 4, "spark.dynamicAllocation.enabled": False}
        ),
    )

    assert completed.returncode == 0
    arguments = completed.stdout.splitlines()
    assert arguments[:6] == [
        "--master",
        "k8s://https://kubernetes.default.svc",
        "--deploy-mode",
        "cluster",
        "--name",
        "artio-orchestra-spark-job",
    ]
    assert "spark.kubernetes.namespace=finance" in arguments
    assert "spark.kubernetes.authenticate.driver.serviceAccountName=finance-spark" in arguments
    assert "spark.executor.instances=4" in arguments
    assert "spark.dynamicAllocation.enabled=false" in arguments
    assert "spark.kubernetes.driverEnv.ARTIO_ORCHESTRA_RUNTIME_IDENTITY_REF=irsa:finance-spark" in arguments
    assert arguments[-3:] == ["s3a://artifacts/jobs/ledger.py", "--date", "2026-07-29"]


def test_jar_application_requires_and_passes_main_class(tmp_path: Path) -> None:
    missing = run_entrypoint(tmp_path, "local:///opt/jobs/ledger.jar")
    completed = run_entrypoint(
        tmp_path,
        "local:///opt/jobs/ledger.jar",
        ARTIO_ORCHESTRA_SPARK_MAIN_CLASS="com.xogta.Ledger",
    )

    assert missing.returncode == 64
    assert "ARTIO_ORCHESTRA_SPARK_MAIN_CLASS is required" in missing.stderr
    assert completed.returncode == 0
    assert completed.stdout.splitlines()[-3:] == [
        "--class",
        "com.xogta.Ledger",
        "local:///opt/jobs/ledger.jar",
    ]


def test_runner_accepts_canonical_abfss_application_uri(tmp_path: Path) -> None:
    completed = run_entrypoint(
        tmp_path,
        "abfss://artifacts@storage.dfs.core.windows.net/jobs/ledger.py",
    )

    assert completed.returncode == 0
    assert completed.stdout.splitlines()[-1] == (
        "abfss://artifacts@storage.dfs.core.windows.net/jobs/ledger.py"
    )


def test_runner_rejects_unsupported_resources_and_protected_overrides(tmp_path: Path) -> None:
    mounted = run_entrypoint(tmp_path, "file:///work/ledger.py")
    credentials = run_entrypoint(tmp_path, "https://user:password@example/ledger.py")
    override = run_entrypoint(
        tmp_path,
        "gs://artifacts/ledger.py",
        ARTIO_ORCHESTRA_SPARK_CONF_JSON='{"spark.master":"local[*]"}',
    )
    static_key = run_entrypoint(
        tmp_path,
        "s3a://artifacts/ledger.py",
        ARTIO_ORCHESTRA_SPARK_CONF_JSON='{"spark.hadoop.fs.s3a.secret.key":"private"}',
    )

    assert mounted.returncode == 64
    assert "unsupported" in mounted.stderr
    assert credentials.returncode == 64
    assert "credentials" in credentials.stderr
    assert override.returncode == 64
    assert "attempts to override spark.master" in override.stderr
    assert static_key.returncode == 64
    assert "must use workload identity" in static_key.stderr
    assert "private" not in static_key.stderr


def test_spark_image_uses_official_multiarch_base_and_non_root_user() -> None:
    dockerfile = (RUNNER_ROOT / "Dockerfile").read_text(encoding="utf-8")

    assert "FROM apache/spark:3.5.6-scala2.12-java17-python3-ubuntu" in dockerfile
    assert "USER 185:185" in dockerfile
    assert 'ENTRYPOINT ["/opt/artio-orchestra/spark-runner"]' in dockerfile