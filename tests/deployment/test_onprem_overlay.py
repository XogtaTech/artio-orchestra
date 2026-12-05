from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
OVERLAY_ROOT = REPOSITORY_ROOT / "deploy/overlays/onprem"


def read(name: str) -> str:
    return (OVERLAY_ROOT / name).read_text(encoding="utf-8")


def test_onprem_values_use_private_registry_service_accounts_and_secrets() -> None:
    master = read("master-values.yaml")
    agent = read("agent-values.yaml")

    for values in (master, agent):
        assert "repository: REPLACE_PRIVATE_REGISTRY/artio-orchestra-" in values
        assert "serviceAccount:" in values
        assert "metadataSecretName:" in values
        assert "metadataConnection: null" in values
        assert "secretName:" in values
    assert "secretName: artio-orchestra-master-postgres" in master
    assert "state:" not in master
    assert "name: artio-orchestra-runtime" in agent
    assert "targetEnvironments:" in agent


def test_vault_resources_use_kubernetes_auth_without_credentials() -> None:
    resources = read("vault-secrets.yaml")

    assert "kind: SecretStore" in resources
    assert "vault:" in resources
    assert "kubernetes:" in resources
    assert "serviceAccountRef:" in resources
    assert "caProvider:" in resources
    assert resources.count("kind: ExternalSecret") == 7
    assert "secretKey: dsn" in resources
    assert "secretKey: connection" in resources
    assert "secretKey: webhooks.json" in resources
    for forbidden in ("tokenSecretRef", "clientSecret", "password:"):
        assert forbidden not in resources


def test_onprem_overlay_documents_replacements_and_storage_boundary() -> None:
    readme = read("README.md")

    assert "Replace every `REPLACE_*` token" in readme
    assert "Vault Kubernetes auth" in readme
    assert "sslmode=require" in readme
    assert "MinIO is job artifact/object storage" in readme
    assert "ReadWriteOnce" in readme
    assert "artio-orchestra-master-postgres" in readme