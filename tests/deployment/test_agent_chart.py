import ast
import json
from pathlib import Path

import pytest
import yaml

from tests.deployment.test_master_chart import _render

REPOSITORY_ROOT = Path(__file__).parents[2]
CHART_ROOT = REPOSITORY_ROOT / "deploy/helm/agent"


def read(relative_path: str) -> str:
    return (CHART_ROOT / relative_path).read_text(encoding="utf-8")


def test_chart_pins_official_airflow_dependency() -> None:
    chart = read("Chart.yaml")
    lock = read("Chart.lock")

    assert "name: airflow" in chart
    assert "version: 1.22.0" in chart
    assert "repository: https://airflow.apache.org" in chart
    assert "version: 1.22.0" in lock


def test_airflow_uses_kubernetes_executor_triggerer_and_external_postgres() -> None:
    values = read("values.yaml")

    assert "executor: KubernetesExecutor" in values
    assert "triggerer:\n    enabled: true" in values
    assert "postgresql:\n    enabled: false" in values
    assert "sslmode: require" in values
    assert "mountPath: /opt/airflow/dags/artio_orchestra_generic.py" in values


def test_agent_consumer_is_hardened_and_uses_secret_reference() -> None:
    deployment = read("templates/agent-deployment.yaml")

    assert "automountServiceAccountToken: false" in deployment
    assert "runAsNonRoot: true" in deployment
    assert "allowPrivilegeEscalation: false" in deployment
    assert 'drop: ["ALL"]' in deployment
    assert "readOnlyRootFilesystem: true" in deployment
    # Secrets are owner-only files named by NAME_FILE, never variables:
    # Orchestra refuses a secret in the environment by default.
    assert "secretRef:" not in deployment.replace("extraEnvFrom", "")
    assert "ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE" in deployment
    assert "- name: ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD\n" not in deployment
    assert "ARTIO_ORCHESTRA_JOURNAL_DATABASE_FILE" in deployment
    assert deployment.count("defaultMode: 0400") == 3
    assert "fsGroup: {{ .Values.agent.fsGroup }}" in deployment
    assert "mountPath: /var/run/artio-orchestra/kafka" in deployment
    assert "mountPath: /var/run/artio-orchestra/runtime-credentials" in deployment
    assert "name: runtime-credentials" in deployment
    assert "medium: Memory" in deployment
    assert "sizeLimit: 16Mi" in deployment
    assert "ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION" in deployment
    assert "ARTIO_ORCHESTRA_REPOSITORY_ROOT" in deployment
    assert "ARTIO_ORCHESTRA_STATE_DATABASE" not in deployment
    assert "ARTIO_ORCHESTRA_JOURNAL_DATABASE" in deployment
    assert "secretName: {{ .Values.agent.journal.secretName }}" in deployment
    assert "ARTIO_ORCHESTRA_CONSUMER_RETRY_MAX_ATTEMPTS" in deployment
    assert "ARTIO_ORCHESTRA_CONSUMER_RETRY_BASE_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_CONSUMER_RETRY_MAX_SECONDS" in deployment
    assert "mountPath: /var/lib/artio-orchestra" in deployment
    assert "kind: PersistentVolumeClaim" in deployment
    for forbidden in ("sasl.password", "private-key", "password:"):
        assert forbidden not in deployment.lower()


def test_agent_has_heartbeat_based_health_probes() -> None:
    deployment = read("templates/agent-deployment.yaml")
    schema = json.loads(read("values.schema.json"))

    assert deployment.count("artio_orchestra_core.health") == 2
    assert "health" in schema["properties"]["agent"]["required"]
    assert schema["properties"]["agent"]["properties"]["health"]["properties"][
        "workerMaxAgeSeconds"
    ]["exclusiveMinimum"] == 0


def test_agent_network_policy_denies_ingress_and_requires_explicit_egress() -> None:
    policy = read("templates/network-policy.yaml")
    values = read("values.yaml")
    schema = json.loads(read("values.schema.json"))

    assert "name: {{ include \"artio-orchestra-agent.name\" . }}-deny-ingress" in policy
    assert "ingress: []" in policy
    assert "kubernetes.io/metadata.name: kube-system" in policy
    assert "cidr: {{ .cidr | quote }}" in policy
    assert "ingressEnabled: true" in values
    assert "egressEnabled: false" in values
    network = schema["properties"]["agent"]["properties"]["networkPolicy"]
    assert network["allOf"][0]["then"]["properties"]["egressRules"]["minItems"] == 1


def test_single_generic_dag_is_unscheduled_and_parameterized() -> None:
    source = read("files/dags/artio_orchestra_generic.py")
    tree = ast.parse(source)

    dag_calls = [
        node
        for node in ast.walk(tree)
        if isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "DAG"
    ]
    assert len(dag_calls) == 1
    assert 'dag_id="artio_orchestra_generic"' in source
    assert "schedule=None" in source
    assert 'params={"dispatch": {}}' in source
    assert "extra_attributes_base64" in source


def test_values_schema_rejects_invalid_identity_shapes() -> None:
    schema = json.loads(read("values.schema.json"))

    replicas = schema["properties"]["agent"]["properties"]["replicas"]
    assert replicas["minimum"] == 1
    document_rules = schema["allOf"]
    kafka_rule = next(
        rule
        for rule in document_rules
        if rule["if"]["properties"].get("transport") == {"const": "kafka"}
    )
    assert kafka_rule["then"]["properties"]["agent"]["properties"]["replicas"] == {
        "const": 1
    }
    assert "state" in schema["properties"]["agent"]["required"]
    assert "consumerRetry" in schema["properties"]["agent"]["required"]
    assert schema["definitions"]["id"]["pattern"].startswith("^")
    assert schema["properties"]["agent"]["properties"]["serviceAccount"]["properties"][
        "annotations"
    ]["additionalProperties"]["type"] == "string"
    assert schema["properties"]["agent"]["properties"]["podLabels"][
        "additionalProperties"
    ]["type"] == "string"
    assert schema["properties"]["agent"]["properties"]["serviceAccount"]["allOf"][0][
        "then"
    ]["properties"]["name"]["minLength"] == 1


def test_agent_supports_annotated_workload_identity_service_account() -> None:
    service_account = read("templates/service-account.yaml")
    deployment = read("templates/agent-deployment.yaml")

    assert "kind: ServiceAccount" in service_account
    assert ".Values.agent.serviceAccount.annotations" in service_account
    assert "automountServiceAccountToken: false" in service_account
    assert ".Values.agent.podLabels" in deployment
    assert "serviceAccountName:" in deployment


def test_managed_runtimes_and_log_streaming_render_conditionally() -> None:
    values = read("values.yaml")
    schema = json.loads(read("values.schema.json"))
    agent_schema = schema["properties"]["agent"]["properties"]

    assert "managedRuntimes: []" in values
    assert "enabled: false" in values
    assert "path: /var/lib/artio-orchestra/logs" in values
    # Only bare-boto3-constructible runtimes may be enabled through values.
    assert agent_schema["managedRuntimes"]["items"]["enum"] == [
        "lambda",
        "glue",
        "emr",
    ]
    assert agent_schema["logs"]["properties"]["path"]["pattern"] == "^/"
    assert "managedRuntimes" in schema["properties"]["agent"]["required"]
    assert "logs" in schema["properties"]["agent"]["required"]

    deployment = read("templates/agent-deployment.yaml")
    assert "{{- if .Values.agent.managedRuntimes }}" in deployment
    assert "ARTIO_ORCHESTRA_MANAGED_RUNTIMES" in deployment
    assert "{{- if .Values.agent.logs.enabled }}" in deployment
    assert "ARTIO_ORCHESTRA_AGENT_LOG_DIRECTORY" in deployment


def test_postgres_transport_enables_multi_replica_and_shared_journal() -> None:
    deployment = read("templates/agent-deployment.yaml")
    values = read("values.yaml")

    assert "ARTIO_ORCHESTRA_TRANSPORT" in deployment
    assert "ARTIO_ORCHESTRA_BUS_DATABASE" in deployment
    assert "{{- if eq .Values.transport \"postgres\" }}" in deployment
    # Kafka-only plumbing is conditional in postgres mode.
    assert "{{- if eq .Values.transport \"kafka\" }}" in deployment
    # In postgres mode the journal is shared: per-pod state is ephemeral.
    assert "# Durable agent state (execution journal) lives in PostgreSQL" in deployment
    assert "transport: kafka" in values
    assert "secretName: artio-orchestra-bus-database" in values
    # On Kafka the journal has no bus database and reads its own Secret.
    assert "secretName: artio-orchestra-agent-journal" in values
    schema = json.loads(read("values.schema.json"))
    assert "journal" in schema["properties"]["agent"]["required"]


def test_image_tag_defaults_to_the_chart_app_version() -> None:
    # A hard-coded default tag named an image no registry held; the release
    # workflow sets --app-version, so the chart's appVersion is the image.
    values = read("values.yaml")
    chart = read("Chart.yaml")
    assert 'tag: ""' in values
    assert 'appVersion: "0.1.0"' not in chart
    for template in sorted((CHART_ROOT / "templates").glob("*.yaml")):
        text = template.read_text(encoding="utf-8")
        if ".Values.agent.image.repository" in text:
            assert ".Values.agent.image.tag }}" not in text, template.name
            assert ".Values.agent.image.tag | default .Chart.AppVersion }}" in text, template.name


def test_postgres_ca_is_optional_and_mounted_beside_every_dsn() -> None:
    values = read("values.yaml")
    helpers = read("templates/_helpers.tpl")
    schema = json.loads(read("values.schema.json"))

    assert 'postgresTls:\n  caSecretName: ""\n  caSecretKey: ca.crt' in values
    assert "mountPath: /var/run/artio-orchestra/postgres-ca" in helpers
    assert "defaultMode: 0444" in helpers
    assert "path: ca.crt" in helpers
    assert "postgresTls" in schema["properties"]
    deployment = read("templates/agent-deployment.yaml")
    assert deployment.count('include "artio-orchestra-agent.postgresCaMount"') == 1
    assert deployment.count('include "artio-orchestra-agent.postgresCaVolume"') == 1
    assert deployment.count("{{- if .Values.postgresTls.caSecretName }}") == 2


def test_local_pod_isolation_and_the_job_environment_allowlist_are_settings():
    import re

    values = read("values.yaml")
    deployment = read("templates/agent-deployment.yaml")
    agent = json.loads(read("values.schema.json"))["properties"]["agent"]["properties"]

    assert "localIsolation: auto" in values and "jobEnvAllowlist: []" in values
    assert "ARTIO_ORCHESTRA_LOCAL_ISOLATION" in deployment
    assert "ARTIO_ORCHESTRA_JOB_ENV_ALLOWLIST" in deployment
    assert agent["localIsolation"]["enum"] == ["auto", "required"]
    name = re.compile(agent["jobEnvAllowlist"]["items"]["pattern"])
    artio = re.compile(agent["jobEnvAllowlist"]["items"]["not"]["pattern"])
    assert name.match("AWS_REGION") and name.match("VENDOR_*")
    assert not name.match("BAD-NAME") and artio.match("ARTIO_ORCHESTRA_BUS_DATABASE")


@pytest.mark.parametrize(("retention", "days", "batch", "interval"), (
    ("absent", "30", "1000", "3600"),  # `helm upgrade --reuse-values` from v1.6.6
    (None, "30", "1000", "3600"),
    ({}, "30", "1000", "3600"),
    ({"days": 90}, "90", "1000", "3600"),
    ({"days": 7, "batchSize": 1000000, "purgeIntervalSeconds": 60}, "7", "1000000", "60"),
))
def test_chart_sets_the_journal_retention_with_or_without_the_values(
    tmp_path, retention, days, batch, interval
) -> None:
    values = yaml.safe_load(read("values.yaml"))
    assert values["agent"].pop("retention") == {"days": 30, "batchSize": 1000, "purgeIntervalSeconds": 3600}
    if retention != "absent":
        values["agent"]["retention"] = retention
    settings, _ = _render(tmp_path, values, chart_root=CHART_ROOT)
    assert list(settings.values()) == [{
        "ARTIO_ORCHESTRA_RETENTION_DAYS": days,
        "ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE": batch,
        "ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS": interval,
    }]


@pytest.mark.parametrize(("limit", "seconds", "grace"), (
    ("absent", "600", 660),  # `helm upgrade --reuse-values` from v1.6.7
    (0, "0", 60),
    (7200, "7200", 7260),
))
def test_the_pod_outlives_the_time_a_stopping_agent_gives_its_jobs(tmp_path, limit, seconds, grace) -> None:
    from artio_orchestra_agent.app import REPORT_SECONDS

    values = yaml.safe_load(read("values.yaml"))
    assert values["agent"].pop("stopLimitSeconds") == 600
    if limit != "absent":
        values["agent"]["stopLimitSeconds"] = limit
    _, rendered = _render(tmp_path, values, chart_root=CHART_ROOT)
    [pod] = [
        document["spec"]["template"]["spec"] for document in yaml.safe_load_all(rendered)
        if document and document["kind"] == "Deployment"]
    [agent] = [container for container in pod["containers"] if container["name"] == "agent"]
    assert {"name": "ARTIO_ORCHESTRA_STOP_LIMIT_SECONDS", "value": seconds} in agent["env"]
    assert pod["terminationGracePeriodSeconds"] == grace > float(seconds) + 10 + REPORT_SECONDS
