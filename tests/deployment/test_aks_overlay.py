from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
OVERLAY_ROOT = REPOSITORY_ROOT / "deploy/overlays/aks"


def read(name: str) -> str:
    return (OVERLAY_ROOT / name).read_text(encoding="utf-8")


def test_aks_values_use_acr_workload_identity_and_external_secrets() -> None:
    master = read("master-values.yaml")
    agent = read("agent-values.yaml")

    for values in (master, agent):
        assert ".azurecr.io/" in values
        assert "azure.workload.identity/client-id:" in values
        assert 'azure.workload.identity/use: "true"' in values
        assert "metadataSecretName:" in values
        assert "metadataConnection: null" in values
        assert "secretName:" in values
    assert "secretName: artio-orchestra-master-postgres" in master
    assert "state:" not in master
    assert "name: artio-orchestra-runtime" in agent
    assert "targetEnvironments:" in agent


def test_key_vault_resources_use_federated_identity_without_credentials() -> None:
    resources = read("key-vault-secrets.yaml")

    assert "kind: SecretStore" in resources
    assert "authType: WorkloadIdentity" in resources
    assert "serviceAccountRef:" in resources
    assert resources.count("kind: ExternalSecret") == 7
    assert "secretKey: dsn" in resources
    assert "secretKey: connection" in resources
    assert "secretKey: webhooks.json" in resources
    for forbidden in ("clientSecret", "password:", "secretAccessKey"):
        assert forbidden not in resources


def test_aks_overlay_documents_required_replacements_and_storage_boundary() -> None:
    readme = read("README.md")

    assert "Replace every `REPLACE_*` token" in readme
    assert "AcrPull" in readme
    assert "sslmode=require" in readme
    assert "Blob is job artifact/object storage" in readme
    assert "artio-orchestra-master-postgres" in readme