import re
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]


def read(relative_path: str) -> str:
    return (REPOSITORY_ROOT / relative_path).read_text(encoding="utf-8")


def _final_stage(dockerfile: str) -> str:
    return dockerfile[dockerfile.rindex("\nFROM "):]


def _assert_distroless_runtime(dockerfile: str, extras: str) -> None:
    froms = re.findall(r"^FROM (\S+)", dockerfile, re.M)
    # Every base is pinned by digest, except the final stage, which names the
    # pinned runtime-base stage.
    for image in froms[:-1]:
        assert re.search(r"@sha256:[0-9a-f]{64}$", image), image
    assert froms[-1] == "runtime-base"
    assert re.search(
        r"^FROM gcr\.io/distroless/python3-debian\d+:nonroot@sha256:[0-9a-f]{64} AS runtime-base$",
        dockerfile, re.M)
    # The services are installed into a virtual environment in the build
    # stage; the installer is removed before it is copied.
    assert '-m pip install --no-cache-dir -c constraints.txt "{}"'.format(extras) in dockerfile
    assert "-m pip uninstall --yes pip setuptools wheel" in dockerfile
    final = _final_stage(dockerfile)
    assert "COPY --from=build /opt/artio-orchestra /opt/artio-orchestra" in final
    # No shell in the runtime: nothing in the final stage runs one.
    assert not re.search(r"^RUN ", final, re.M)
    assert "ARTIO_ORCHESTRA_REPOSITORY_ROOT=/app" in final
    assert "PATH=/opt/artio-orchestra/bin:" in final
    assert "USER 10001:10001" in final
    # The base's entrypoint (the interpreter) is cleared so the chart's args
    # are the command; the health check is exec form.
    assert "ENTRYPOINT []" in final
    assert re.search(r'^    CMD \["python", ', final, re.M)


def test_master_image_installs_runtime_and_runs_unprivileged() -> None:
    dockerfile = read("master/Dockerfile")

    _assert_distroless_runtime(dockerfile, ".[kafka,aws]")
    assert 'CMD ["uvicorn", "artio_orchestra_master.api:app"' in dockerfile


def test_agent_image_installs_runtime_and_runs_unprivileged() -> None:
    dockerfile = read("agent/Dockerfile")

    _assert_distroless_runtime(dockerfile, ".[kafka]")
    assert 'CMD ["python", "-m", "artio_orchestra_agent"]' in dockerfile


def test_charts_never_need_a_shell_in_orchestra_images() -> None:
    # The images have no shell: every command and probe the charts give them
    # is an argv that starts with a program on the image's PATH.
    for chart in ("master", "agent"):
        for template in (REPOSITORY_ROOT / "deploy/helm" / chart / "templates").glob("*.yaml"):
            text = template.read_text(encoding="utf-8")
            assert not re.search(r"[\[\s\"']sh[\"']?\s*,\s*[\"']-", text), template
            assert "/bin/sh" not in text and "bash" not in text, template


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
        assert "COPY --chown=10001:10001 . /app" not in dockerfile
        assert "COPY --chown=10001:10001 schemas /app/schemas" in dockerfile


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
