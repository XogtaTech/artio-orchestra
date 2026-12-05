from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
OVERLAY_ROOT = REPOSITORY_ROOT / "deploy/overlays/gke"


def read(name: str) -> str:
    return (OVERLAY_ROOT / name).read_text(encoding="utf-8")


def test_gke_values_use_artifact_registry_workload_identity_and_secrets() -> None:
    master = read("master-values.yaml")
    agent = read("agent-values.yaml")

    for values in (master, agent):
        assert "-docker.pkg.dev/" in values
        assert "/artio-orchestra-" in values
        assert "iam.gke.io/gcp-service-account:" in values
        assert "metadataSecretName:" in values
        assert "metadataConnection: null" in values
        assert "secretName:" in values
    assert "secretName: artio-orchestra-master-postgres" in master
    assert "state:" not in master
    assert "name: artio-orchestra-runtime" in agent
    assert "targetEnvironments:" in agent


def test_secret_manager_resources_use_workload_identity_without_keys() -> None:
    resources = read("secret-manager.yaml")

    assert "kind: SecretStore" in resources
    assert "gcpsm:" in resources
    assert "workloadIdentity:" in resources
    assert "serviceAccountRef:" in resources
    assert resources.count("kind: ExternalSecret") == 7
    assert "secretKey: dsn" in resources
    assert "secretKey: connection" in resources
    assert "secretKey: webhooks.json" in resources
    for forbidden in ("serviceAccountKeySecretRef", "private_key", "password:"):
        assert forbidden not in resources


def test_gke_overlay_documents_replacements_and_storage_boundary() -> None:
    readme = read("README.md")

    assert "Replace every `REPLACE_*` token" in readme
    assert "Workload Identity Federation for GKE" in readme
    assert "sslmode=require" in readme
    assert "GCS is job artifact/object storage" in readme
    assert "artio-orchestra-master-postgres" in readme