import json
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
CHART_ROOT = REPOSITORY_ROOT / "deploy/helm/postgres"


def read(relative_path: str) -> str:
    return (CHART_ROOT / relative_path).read_text(encoding="utf-8")


def test_postgres_chart_provisions_single_writer_tls_stateful_storage() -> None:
    chart = read("Chart.yaml")
    values = read("values.yaml")
    statefulset = read("templates/statefulset.yaml")
    service = read("templates/service.yaml")

    assert "name: artio-orchestra-postgres" in chart
    assert 'tag: "17-alpine"' in values
    assert "kind: StatefulSet" in statefulset
    assert "replicas: 1" in statefulset
    assert "POSTGRES_PASSWORD" in statefulset
    assert "secretKeyRef:" in statefulset
    assert "ssl=on" in statefulset
    assert "ssl_cert_file" in statefulset
    assert "kind: PersistentVolumeClaim" in read("templates/storage.yaml")
    assert "clusterIP: None" in service
    assert "name: {{ include \"artio-orchestra-postgres.fullname\" . }}-rw" in service


def test_postgres_chart_has_backup_and_restore_verification_contract() -> None:
    values = read("values.yaml")
    backup = read("templates/backup.yaml")
    restore = read("templates/restore-test.yaml")

    assert "enabled: true" in values
    assert "kind: CronJob" in backup
    assert "pg_dump --format=custom" in backup
    assert "retentionDays" in backup
    assert "pg_restore --exit-on-error" in restore
    assert "dropdb" in restore
    assert "restoreTest.existingBackupClaim is required" in restore


def test_postgres_chart_schema_requires_secret_and_positive_retention() -> None:
    schema = json.loads(read("values.schema.json"))
    postgres = schema["properties"]["postgres"]

    assert postgres["properties"]["auth"]["required"] == [
        "existingSecret",
        "passwordKey",
    ]
    assert postgres["properties"]["tls"]["properties"]["enabled"]["type"] == "boolean"
    assert postgres["properties"]["backup"]["properties"]["retentionDays"]["minimum"] == 1


def test_postgres_chart_network_policy_limits_database_ingress() -> None:
    policy = read("templates/network-policy.yaml")

    assert "kind: NetworkPolicy" in policy
    assert "policyTypes: [Ingress, Egress]" in policy
    assert "port: {{ .Values.postgres.service.port }}" in policy
    assert "port: 53" in policy
