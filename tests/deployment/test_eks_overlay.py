from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
OVERLAY_ROOT = REPOSITORY_ROOT / "deploy/overlays/eks"


def read(name: str) -> str:
    return (OVERLAY_ROOT / name).read_text(encoding="utf-8")


def test_eks_values_use_ecr_irsa_and_external_database_secrets() -> None:
    master = read("master-values.yaml")
    agent = read("agent-values.yaml")

    for values in (master, agent):
        assert ".dkr.ecr." in values
        assert ".amazonaws.com/artio-orchestra-" in values
        assert "eks.amazonaws.com/role-arn:" in values
        assert "metadataSecretName:" in values
        assert "metadataConnection: null" in values
        assert "secretName:" in values
    assert "secretName: artio-orchestra-master-postgres" in master
    assert "state:" not in master
    assert "name: artio-orchestra-runtime" in agent
    assert "targetEnvironments:" in agent


def test_secrets_manager_resources_use_irsa_without_credentials() -> None:
    resources = read("secrets-manager.yaml")

    assert "kind: SecretStore" in resources
    assert "service: SecretsManager" in resources
    assert "jwt:" in resources
    assert "serviceAccountRef:" in resources
    assert resources.count("kind: ExternalSecret") == 7
    assert "secretKey: dsn" in resources
    assert "secretKey: connection" in resources
    assert "secretKey: webhooks.json" in resources
    for forbidden in ("accessKeyID", "secretAccessKey", "password:"):
        assert forbidden not in resources


def test_eks_overlay_documents_required_replacements_and_storage_boundary() -> None:
    readme = read("README.md")

    assert "Replace every `REPLACE_*` token" in readme
    assert "IAM OIDC provider" in readme
    assert "sslmode=require" in readme
    assert "S3 is job artifact/object storage" in readme
    assert "EBS" in readme
    assert "artio-orchestra-master-postgres" in readme