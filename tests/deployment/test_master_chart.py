import json
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
CHART_ROOT = REPOSITORY_ROOT / "deploy/helm/master"


def read(relative_path: str) -> str:
    return (CHART_ROOT / relative_path).read_text(encoding="utf-8")


def test_chart_pins_official_airflow_dependency() -> None:
    chart = read("Chart.yaml")
    lock = read("Chart.lock")

    assert "name: airflow" in chart
    assert "version: 1.22.0" in chart
    assert "repository: https://airflow.apache.org" in chart
    assert "version: 1.22.0" in lock


def test_master_airflow_uses_external_tls_postgres() -> None:
    values = read("values.yaml")

    assert "executor: KubernetesExecutor" in values
    assert "triggerer:\n    enabled: true" in values
    assert "postgresql:\n    enabled: false" in values
    assert "sslmode: require" in values


def test_outcome_consumer_is_executable_hardened_and_secret_backed() -> None:
    deployment = read("templates/outcome-consumer.yaml")

    assert 'args: ["python", "-m", "artio_orchestra_master", "outcome-consumer"]' in deployment
    assert "automountServiceAccountToken: false" in deployment
    assert "runAsNonRoot: true" in deployment
    assert "allowPrivilegeEscalation: false" in deployment
    assert 'drop: ["ALL"]' in deployment
    assert "readOnlyRootFilesystem: true" in deployment
    assert "mountPath: /var/run/artio-orchestra/kafka" in deployment
    assert "ARTIO_ORCHESTRA_STATE_DATABASE" in deployment
    assert "ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN" in deployment
    assert "mountPath: /var/lib/artio-orchestra" in deployment
    assert "secretRef:" in deployment
    for forbidden in ("sasl.password", "private-key", "password:"):
        assert forbidden not in deployment.lower()


def test_values_schema_constrains_master_identity() -> None:
    schema = json.loads(read("values.schema.json"))

    assert schema["definitions"]["id"]["pattern"].startswith("^")
    assert "tenantId" in schema["properties"]["master"]["required"]
    master = schema["properties"]["master"]
    assert master["properties"]["replicas"]["minimum"] == 1
    assert any(
        rule.get("then", {}).get("properties", {}).get("replicas", {}).get("const") == 1
        for rule in master["allOf"]
    )
    assert schema["properties"]["master"]["properties"]["serviceAccount"]["properties"][
        "annotations"
    ]["additionalProperties"]["type"] == "string"
    assert schema["properties"]["master"]["properties"]["podLabels"][
        "additionalProperties"
    ]["type"] == "string"
    assert schema["properties"]["master"]["properties"]["serviceAccount"]["allOf"][0][
        "then"
    ]["properties"]["name"]["minLength"] == 1


def test_master_pods_support_annotated_workload_identity_service_account() -> None:
    service_account = read("templates/service-account.yaml")
    control = read("templates/control-plane.yaml")
    outcome = read("templates/outcome-consumer.yaml")

    assert "kind: ServiceAccount" in service_account
    assert ".Values.master.serviceAccount.annotations" in service_account
    assert "automountServiceAccountToken: false" in service_account
    assert ".Values.master.podLabels" in control
    assert ".Values.master.podLabels" in outcome
    assert "serviceAccountName:" in control
    assert "serviceAccountName:" in outcome


def test_control_pod_runs_api_and_scheduler_on_shared_state() -> None:
    deployment = read("templates/control-plane.yaml")

    assert "kind: PersistentVolumeClaim" in deployment
    assert 'accessModes: ["ReadWriteOnce"]' in deployment
    assert "type: Recreate" in deployment
    assert "artio_orchestra_master.api:app" in deployment
    assert 'args: ["python", "-m", "artio_orchestra_master", "scheduler"]' in deployment
    assert "ARTIO_ORCHESTRA_REGISTRY_DATABASE" in deployment
    assert "ARTIO_ORCHESTRA_STATE_DATABASE" in deployment
    assert "ARTIO_ORCHESTRA_SCHEDULER_MAX_CATCHUP_DISPATCHES" in deployment
    assert "ARTIO_ORCHESTRA_SCHEDULER_MAX_CATCHUP_MINUTES" in deployment
    assert "ARTIO_ORCHESTRA_SCHEDULER_LEADER_LEASE_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_SCHEDULER_LEADER_ID" in deployment
    assert "fieldPath: metadata.name" in deployment
    assert "mountPath: /var/lib/artio-orchestra" in deployment
    assert "automountServiceAccountToken: false" in deployment
    assert deployment.count("readOnlyRootFilesystem: true") == 4
    assert deployment.count('drop: ["ALL"]') == 4
    assert "kind: Service" in deployment


def test_master_registry_can_use_secret_backed_postgres() -> None:
    values = read("values.yaml")
    deployment = read("templates/control-plane.yaml")
    outcome = read("templates/outcome-consumer.yaml")
    schema = json.loads(read("values.schema.json"))

    assert "registry:\n    postgres:" in values
    assert "ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN" in deployment
    assert deployment.count("ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND") == 3
    assert "ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND" in outcome
    assert "master.registry.postgres.secretName" in deployment
    assert "registry" in schema["properties"]["master"]["required"]
    assert schema["properties"]["master"]["properties"]["registry"]["properties"]["postgres"]["properties"]["enabled"]["type"] == "boolean"
    assert schema["properties"]["master"]["properties"]["storageBackend"]["enum"] == ["sqlite", "split", "postgres"]
    assert schema["properties"]["master"]["properties"]["replicas"]["minimum"] == 1
    assert 'eq .Values.master.storageBackend "postgres"' in deployment
    assert "type: RollingUpdate" in deployment


def test_master_api_defaults_to_rotating_jwks_authentication() -> None:
    values = read("values.yaml")
    deployment = read("templates/control-plane.yaml")
    schema = json.loads(read("values.schema.json"))

    assert "auth:\n    mode: jwks" in values
    assert "ARTIO_ORCHESTRA_AUTH_MODE" in deployment
    assert "ARTIO_ORCHESTRA_OIDC_JWKS_URL" in deployment
    assert "ARTIO_ORCHESTRA_OIDC_JWKS_CACHE_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_OIDC_HMAC_SECRET" in deployment
    auth = schema["properties"]["master"]["properties"]["auth"]
    assert auth["properties"]["mode"]["enum"] == ["header", "jwt", "jwks"]
    assert auth["properties"]["jwksCacheSeconds"]["minimum"] == 1


def test_master_containers_have_dependency_aware_health_probes() -> None:
    control = read("templates/control-plane.yaml")
    outcome = read("templates/outcome-consumer.yaml")
    schema = json.loads(read("values.schema.json"))

    assert "path: /health/ready" in control
    assert control.count("path: /health/live") == 2
    assert control.count("artio_orchestra_core.health") == 4
    assert outcome.count("artio_orchestra_core.health") == 2
    assert "ARTIO_ORCHESTRA_CONSUMER_RETRY_MAX_ATTEMPTS" in outcome
    assert "ARTIO_ORCHESTRA_CONSUMER_RETRY_BASE_SECONDS" in outcome
    assert "ARTIO_ORCHESTRA_CONSUMER_RETRY_MAX_SECONDS" in outcome
    assert "health" in schema["properties"]["master"]["required"]
    assert schema["properties"]["master"]["properties"]["health"]["properties"][
        "workerMaxAgeSeconds"
    ]["exclusiveMinimum"] == 0


def test_master_automates_verified_state_backups() -> None:
    values = read("values.yaml")
    deployment = read("templates/control-plane.yaml")
    storage = read("templates/backup-storage.yaml")
    schema = json.loads(read("values.schema.json"))

    assert "backup:\n    enabled: true" in values
    assert "name: state-backup" in deployment
    assert "python -m artio_orchestra_master.recovery backup" in deployment
    assert "--retention-days" in deployment
    assert "name: backups" in deployment
    assert "kind: PersistentVolumeClaim" in storage
    backup = schema["properties"]["master"]["properties"]["backup"]
    assert backup["properties"]["intervalSeconds"]["minimum"] == 60
    assert backup["properties"]["retentionDays"]["minimum"] == 1


def test_master_network_policy_denies_ingress_and_requires_explicit_egress() -> None:
    policy = read("templates/network-policy.yaml")
    values = read("values.yaml")
    schema = json.loads(read("values.schema.json"))

    assert "name: {{ include \"artio-orchestra-master.name\" . }}-deny-ingress" in policy
    assert "ingress: []" in policy
    assert "app.kubernetes.io/component: control" in policy
    assert "port: {{ .Values.master.api.port }}" in policy
    assert "kubernetes.io/metadata.name: kube-system" in policy
    assert "cidr: {{ .cidr | quote }}" in policy
    assert "ingressEnabled: true" in values
    assert "egressEnabled: false" in values
    network = schema["properties"]["master"]["properties"]["networkPolicy"]
    assert network["allOf"][0]["then"]["properties"]["egressRules"]["minItems"] == 1


def test_control_pod_delivers_notifications_from_secret_backed_channels() -> None:
    deployment = read("templates/control-plane.yaml")
    schema = json.loads(read("values.schema.json"))

    assert 'args: ["python", "-m", "artio_orchestra_master", "notification-delivery"]' in deployment
    assert "ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS" in deployment
    assert "secretKeyRef:" in deployment
    assert "ARTIO_ORCHESTRA_NOTIFICATION_RETRY_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_NOTIFICATION_LEASE_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_NOTIFICATION_BATCH_SIZE" in deployment
    assert deployment.count("mountPath: /var/lib/artio-orchestra\n") == 4
    assert "notifications" in schema["properties"]["master"]["required"]
    assert schema["properties"]["master"]["properties"]["notifications"]["properties"]["batchSize"]["minimum"] == 1
