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
    assert "POSTGRES_PASSWORD_FILE" in statefulset
    assert "secretKeyRef:" not in statefulset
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


def test_postgres_chart_hardens_every_workload() -> None:
    values = read("values.yaml")
    helpers = read("templates/_helpers.tpl")

    assert "runAsUser: 10070" in values
    assert "type: RuntimeDefault" in values
    assert 'digest: "sha256:' in values
    assert "readOnlyRootFilesystem: true" in helpers
    assert 'drop: ["ALL"]' in helpers
    assert "allowPrivilegeEscalation: false" in helpers
    for template in ("statefulset.yaml", "backup.yaml", "restore-test.yaml"):
        workload = read(f"templates/{template}")
        assert "automountServiceAccountToken: false" in workload, template
        assert "containerSecurityContext" in workload, template
        assert "artio-orchestra-postgres.image" in workload, template
        assert "postgres-auth" in workload, template
        assert "secretKeyRef:" not in workload, template
        assert "resources:" in workload, template
    statefulset = read("templates/statefulset.yaml")
    assert "mountPath: /var/run/postgresql" in statefulset
    assert "mountPath: /tmp" in statefulset
