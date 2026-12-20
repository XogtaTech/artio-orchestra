import re
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]


def read(relative_path: str) -> str:
    return (REPOSITORY_ROOT / relative_path).read_text(encoding="utf-8")


def test_master_image_installs_runtime_and_runs_unprivileged() -> None:
    dockerfile = read("master/Dockerfile")

    assert "FROM python:3.11-slim-bookworm" in dockerfile
    assert "ARTIO_ORCHESTRA_REPOSITORY_ROOT=/app" in dockerfile
    assert 'python -m pip install --no-cache-dir -c constraints.txt ".[kafka,aws]"' in dockerfile
    assert "USER 10001:10001" in dockerfile
    assert 'CMD ["uvicorn", "artio_orchestra_master.api:app"' in dockerfile


def test_agent_image_installs_runtime_and_runs_unprivileged() -> None:
    dockerfile = read("agent/Dockerfile")

    assert "FROM python:3.11-slim-bookworm" in dockerfile
    assert "ARTIO_ORCHESTRA_REPOSITORY_ROOT=/app" in dockerfile
    assert 'python -m pip install --no-cache-dir -c constraints.txt ".[kafka]"' in dockerfile
    assert "USER 10001:10001" in dockerfile
    assert 'CMD ["python", "-m", "artio_orchestra_agent"]' in dockerfile


def test_docker_context_excludes_local_and_generated_state() -> None:
    lines = [
        line.strip()
        for line in read(".dockerignore").splitlines()
        if line.strip() and not line.strip().startswith("#")
    ]

    # Everything is excluded first; only named runtime inputs come back in.
    assert lines[0] == "*"
    included = {line[1:].rstrip("/") for line in lines if line.startswith("!")}
    for path in (".git", ".venv", "tests", "docs", "deploy", "runtime_images", ".github"):
        assert path not in included
    for path in ("**/__pycache__", "ui/node_modules", "ui/dist"):
        assert path in lines


def test_images_copy_runtime_inputs_not_the_whole_tree() -> None:
    for dockerfile in (read("master/Dockerfile"), read("agent/Dockerfile")):
        assert "COPY --chown=artio-orchestra:artio-orchestra . /app" not in dockerfile
        assert "COPY --chown=artio-orchestra:artio-orchestra schemas /app/schemas" in dockerfile


def test_release_publishes_signed_sbom_images_and_oci_charts() -> None:
    workflow = read(".github/workflows/release.yml")

    assert 'tags:\n      - "v*"' in workflow
    assert "id-token: write" in workflow
    assert "packages: write" in workflow
    assert re.search(r"docker/build-push-action@[0-9a-f]{40} # v\d+\.\d+\.\d+", workflow)
    assert "platforms: linux/amd64,linux/arm64" in workflow
    assert "sbom: true" in workflow
    assert "provenance: mode=max" in workflow
    assert 'cosign sign --yes "${IMAGE}@${DIGEST}"' in workflow
    assert "for chart in kafka master agent postgres" in workflow
    assert "helm push" in workflow
    # helm dependency build needs the Airflow repository defined, and cosign
    # needs Docker-config credentials, which helm registry login does not write.
    assert "helm repo add apache-airflow https://airflow.apache.org" in workflow
    charts_job = workflow[workflow.index("\n  charts:"):]
    assert re.search(r"docker/login-action@[0-9a-f]{40}", charts_job)
    assert 'cosign sign --yes "ghcr.io/xogtatech/charts/artio-orchestra-${chart}@${digest}"' in workflow
