import json
import os
import shutil
import subprocess
from pathlib import Path

import pytest
import yaml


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
    assert "ARTIO_ORCHESTRA_POSTGRES_DSN" in deployment
    assert "ARTIO_ORCHESTRA_STATE_DATABASE" not in deployment
    # Secrets are owner-only files named by NAME_FILE, never variables:
    # Orchestra refuses a secret in the environment by default.
    assert "envFrom" not in deployment
    assert "ARTIO_ORCHESTRA_POSTGRES_DSN_FILE" in deployment
    assert "artio-orchestra-master.kafkaSaslEnv" in deployment
    assert "fsGroup: {{ .Values.master.fsGroup }}" in deployment
    for forbidden in ("sasl.password", "private-key", "password:"):
        assert forbidden not in deployment.lower()


def test_values_schema_constrains_master_identity() -> None:
    schema = json.loads(read("values.schema.json"))

    assert schema["definitions"]["id"]["pattern"].startswith("^")
    assert "tenantId" in schema["properties"]["master"]["required"]
    master = schema["properties"]["master"]
    assert master["properties"]["replicas"]["minimum"] == 1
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


def test_control_pod_runs_api_and_scheduler_without_a_state_volume() -> None:
    deployment = read("templates/control-plane.yaml")

    # All state is in PostgreSQL: no volume to own, so the pod rolls.
    assert "kind: PersistentVolumeClaim" not in deployment
    assert "/var/lib/artio-orchestra" not in deployment
    assert 'default "RollingUpdate"' in deployment
    assert "artio_orchestra_master.api:app" in deployment
    assert 'args: ["python", "-m", "artio_orchestra_master", "scheduler"]' in deployment
    for retired in (
        "ARTIO_ORCHESTRA_REGISTRY_DATABASE",
        "ARTIO_ORCHESTRA_STATE_DATABASE",
        "ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND",
        "artio_orchestra_master.recovery",
    ):
        assert retired not in deployment
    assert "ARTIO_ORCHESTRA_SCHEDULER_MAX_CATCHUP_DISPATCHES" in deployment
    assert "ARTIO_ORCHESTRA_SCHEDULER_MAX_CATCHUP_MINUTES" in deployment
    assert "ARTIO_ORCHESTRA_SCHEDULER_LEADER_LEASE_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_SCHEDULER_LEADER_ID" in deployment
    assert "fieldPath: metadata.name" in deployment
    assert "automountServiceAccountToken: false" in deployment
    assert deployment.count("readOnlyRootFilesystem: true") == 3
    assert deployment.count('drop: ["ALL"]') == 3
    assert "kind: Service" in deployment


def test_every_master_process_reads_the_secret_backed_postgres_dsn() -> None:
    values = read("values.yaml")
    deployment = read("templates/control-plane.yaml")
    outcome = read("templates/outcome-consumer.yaml")
    schema = json.loads(read("values.schema.json"))

    assert "  postgres:\n    secretName: artio-orchestra-master-postgres\n    secretKey: dsn" in values
    # api, scheduler and notification-delivery in the control pod.
    # Mounted as a file and named by ARTIO_ORCHESTRA_POSTGRES_DSN_FILE.
    assert deployment.count("- name: ARTIO_ORCHESTRA_POSTGRES_DSN_FILE") == 3
    assert deployment.count("mountPath: /var/run/artio-orchestra/secrets/postgres") == 3
    assert outcome.count("- name: ARTIO_ORCHESTRA_POSTGRES_DSN_FILE") == 1
    assert "- name: ARTIO_ORCHESTRA_POSTGRES_DSN\n" not in deployment + outcome
    helpers = read("templates/_helpers.tpl")
    assert "secretName: {{ .Values.master.postgres.secretName }}\n    defaultMode: 0400" in helpers
    master = schema["properties"]["master"]
    assert "postgres" in master["required"]
    assert master["properties"]["postgres"]["required"] == ["secretName", "secretKey"]
    for retired in ("storageBackend", "registry", "state", "backup"):
        assert retired not in master["properties"]
        assert retired not in master["required"]
    assert not (CHART_ROOT / "templates/backup-storage.yaml").exists()


def test_master_api_defaults_to_rotating_jwks_authentication() -> None:
    values = read("values.yaml")
    deployment = read("templates/control-plane.yaml")
    schema = json.loads(read("values.schema.json"))

    assert "auth:\n    mode: jwks" in values
    assert "ARTIO_ORCHESTRA_AUTH_MODE" in deployment
    assert "ARTIO_ORCHESTRA_OIDC_JWKS_URL" in deployment
    assert "ARTIO_ORCHESTRA_OIDC_JWKS_CACHE_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_OIDC_JWKS_MIN_REFRESH_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_OIDC_JWKS_MAX_STALE_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_OIDC_HMAC_SECRET" in deployment
    auth = schema["properties"]["master"]["properties"]["auth"]
    assert auth["properties"]["mode"]["enum"] == ["header", "jwt", "jwks"]
    assert auth["properties"]["jwksCacheSeconds"]["minimum"] == 1


def test_header_mode_requires_trusted_proxies_and_sees_the_real_peer() -> None:
    values = read("values.yaml")
    deployment = read("templates/control-plane.yaml")
    schema = json.loads(read("values.schema.json"))
    dockerfile = (REPOSITORY_ROOT / "master/Dockerfile").read_text(encoding="utf-8")

    assert "trustedProxies: []" in values
    assert "ARTIO_ORCHESTRA_TRUSTED_PROXIES" in deployment
    # The peer checked against trustedProxies must be the connection's own,
    # not one uvicorn rewrote from X-Forwarded-For.
    assert "- --no-proxy-headers" in deployment
    assert '"--no-proxy-headers"' in dockerfile
    auth = schema["properties"]["master"]["properties"]["auth"]
    assert auth["properties"]["trustedProxies"]["type"] == "array"
    header_rule = next(rule for rule in auth["allOf"]
                       if rule["if"]["properties"]["mode"].get("const") == "header")
    assert header_rule["then"]["required"] == ["trustedProxies"]
    assert header_rule["then"]["properties"]["trustedProxies"]["minItems"] == 1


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
    assert "ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS_FILE" in deployment
    assert "secretName: {{ .Values.master.notifications.secretName }}" in deployment
    assert "ARTIO_ORCHESTRA_NOTIFICATION_RETRY_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_NOTIFICATION_LEASE_SECONDS" in deployment
    assert "ARTIO_ORCHESTRA_NOTIFICATION_BATCH_SIZE" in deployment
    assert "mountPath: /var/lib/artio-orchestra" not in deployment
    assert "notifications" in schema["properties"]["master"]["required"]
    assert schema["properties"]["master"]["properties"]["notifications"]["properties"]["batchSize"]["minimum"] == 1


def test_image_tag_defaults_to_the_chart_app_version() -> None:
    # A hard-coded default tag named an image no registry held; the release
    # workflow sets --app-version, so the chart's appVersion is the image.
    values = read("values.yaml")
    chart = read("Chart.yaml")
    assert 'tag: ""' in values
    assert 'appVersion: "0.1.0"' not in chart
    for template in sorted((CHART_ROOT / "templates").glob("*.yaml")):
        text = template.read_text(encoding="utf-8")
        if ".Values.master.image.repository" in text:
            assert ".Values.master.image.tag }}" not in text, template.name
            assert ".Values.master.image.tag | default .Chart.AppVersion }}" in text, template.name


def test_postgres_ca_is_optional_and_mounted_beside_every_dsn() -> None:
    values = read("values.yaml")
    helpers = read("templates/_helpers.tpl")
    schema = json.loads(read("values.schema.json"))

    assert 'postgresTls:\n  caSecretName: ""\n  caSecretKey: ca.crt' in values
    assert "mountPath: /var/run/artio-orchestra/postgres-ca" in helpers
    assert "defaultMode: 0444" in helpers
    assert "path: ca.crt" in helpers
    assert "postgresTls" in schema["properties"]
    # Every Master container that holds a DSN mounts the CA, only when asked.
    for template, containers in (("templates/control-plane.yaml", 3), ("templates/outcome-consumer.yaml", 1)):
        text = read(template)
        assert text.count('include "artio-orchestra-master.postgresCaMount"') == containers
        assert text.count('include "artio-orchestra-master.postgresCaVolume"') == 1
        assert text.count("{{- if .Values.postgresTls.caSecretName }}") == containers + 1


def test_evidence_archive_runs_as_hardened_cronjobs_off_by_default() -> None:
    template = read("templates/evidence-archive.yaml")
    values = read("values.yaml")
    schema = json.loads(read("values.schema.json"))

    assert "evidenceArchive:\n    enabled: false" in values
    assert "kind: CronJob" in template
    assert "concurrencyPolicy: Forbid" in template
    assert '"export" $archive.exportSchedule "verify" $archive.verifySchedule' in template
    assert "- artio-orchestra\n                - evidence-archive\n                - {{ $command }}" in template
    # The operator audit log is checked against its anchors on verify's schedule.
    assert '"audit-log-verify" $archive.verifySchedule' in template
    assert "- artio-orchestra\n                - audit-log\n                - verify" in template
    assert "ARTIO_ORCHESTRA_POSTGRES_DSN_FILE" in template
    assert "envFrom" not in template
    assert "automountServiceAccountToken: false" in template
    assert "readOnlyRootFilesystem: true" in template
    assert 'drop: ["ALL"]' in template
    # A target that is not write-once, or a file target with nowhere to go,
    # fails the render rather than the first export.
    assert "s3RetentionDays is required for an s3:// archive" in template
    assert "existingClaim is required for a file:// archive" in template
    archive = schema["properties"]["master"]["properties"]["evidenceArchive"]
    assert archive["properties"]["pageSize"]["minimum"] == 1


def test_chart_sets_run_history_and_audit_retention_separately() -> None:
    values = yaml.safe_load(read("values.yaml"))
    schema = json.loads(read("values.schema.json"))["properties"]["master"]
    outcome, control = read("templates/outcome-consumer.yaml"), read("templates/control-plane.yaml")

    assert values["master"]["retention"] == {
        "days": 30, "auditDays": 365, "batchSize": 1000, "purgeIntervalSeconds": 3600}
    for setting in ("days", "auditDays", "batchSize", "purgeIntervalSeconds"):
        assert schema["properties"]["retention"]["properties"][setting] == {"type": "integer", "minimum": 1}
    run_history = "ARTIO_ORCHESTRA_RETENTION_DAYS\n              value: {{ include \"artio-orchestra-master.retentionDays\" . | quote }}"
    assert outcome.count(run_history) == 1
    assert control.count(run_history) == 2  # scheduler and notification delivery
    # The outcome consumer is the process that purges the audit log.
    assert ("ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS\n              "
            "value: {{ include \"artio-orchestra-master.auditRetentionDays\" . | quote }}") in outcome


def _render(tmp_path, chart_values, *options, chart_root=CHART_ROOT):
    """Render the chart with ``chart_values`` as its only values.

    That is what `helm upgrade --reuse-values` does: the release's earlier
    values replace this chart's values.yaml, so nothing new in it is there.
    The Airflow subchart is left out; it is fetched only after the tests run.
    """
    if shutil.which("helm") is None:
        assert not os.environ.get("CI"), "CI renders the chart, so it needs helm"
        pytest.skip("helm is not installed")
    chart = tmp_path / "chart"
    shutil.copytree(chart_root, chart, ignore=shutil.ignore_patterns("charts", "Chart.lock"))
    metadata = yaml.safe_load((chart / "Chart.yaml").read_text(encoding="utf-8"))
    del metadata["dependencies"]
    (chart / "Chart.yaml").write_text(yaml.safe_dump(metadata), encoding="utf-8")
    (chart / "values.yaml").write_text(yaml.safe_dump(chart_values), encoding="utf-8")
    rendered = subprocess.run(
        ["helm", "template", "release", str(chart), *options], capture_output=True, text=True)
    assert rendered.returncode == 0, rendered.stderr
    settings = {}
    for document in yaml.safe_load_all(rendered.stdout):
        if document and document["kind"] == "Deployment":
            for container in document["spec"]["template"]["spec"]["containers"]:
                settings[container["name"]] = {
                    item["name"]: item.get("value") for item in container.get("env", ())
                    if "_RETENTION_" in item["name"]}
    return settings, rendered.stdout


@pytest.mark.parametrize(("retention", "days", "audit_days", "batch", "interval"), (
    ("absent", "30", "365", "1000", "3600"),  # v1.6.5's values.yaml exactly
    (None, "30", "365", "1000", "3600"),
    ({}, "30", "365", "1000", "3600"),
    ({"days": 7}, "7", "365", "1000", "3600"),
    ({"days": 30, "auditDays": 1000000}, "30", "1000000", "1000", "3600"),  # as v1.6.6 has it
    ({"batchSize": 1000000, "purgeIntervalSeconds": 60}, "30", "365", "1000000", "60"),
))
def test_chart_renders_with_the_values_of_an_earlier_release(
    tmp_path, retention, days, audit_days, batch, interval
) -> None:
    values = yaml.safe_load(
        (REPOSITORY_ROOT / "tests/fixtures/master-chart-values-v1.6.5.yaml").read_text(encoding="utf-8"))
    assert "retention" not in values["master"]
    if retention != "absent":
        values["master"]["retention"] = retention
    settings, rendered = _render(
        tmp_path, values, "--set", "master.evidenceArchive.enabled=true",
        "--set", "master.evidenceArchive.uri=s3://bucket/archive",
        "--set", "master.evidenceArchive.s3RetentionDays=2555")

    run_history = {
        "ARTIO_ORCHESTRA_RETENTION_DAYS": days,
        "ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE": batch,
        "ARTIO_ORCHESTRA_RETENTION_PURGE_INTERVAL_SECONDS": interval,
    }
    assert settings["scheduler"] == settings["notification-delivery"] == run_history
    assert settings["outcome-consumer"] == {
        **run_history, "ARTIO_ORCHESTRA_AUDIT_RETENTION_DAYS": audit_days}
    assert "audit-log-verify" in rendered


PEM = "-----BEGIN PUBLIC KEY-----\nMCowBQYDK2VwAyEAGb9ECWmEzf6FQbrBZ9w7lshQhqowtrbLDFw4rXAxZuE=\n-----END PUBLIC KEY-----\n"


def _outcome_consumer(rendered):
    documents = [item for item in yaml.safe_load_all(rendered) if item]
    [pod] = [item["spec"]["template"] for item in documents
             if item["kind"] == "Deployment" and item["metadata"]["name"].endswith("-outcome-consumer")]
    [container] = pod["spec"]["containers"]
    maps = {item["metadata"]["name"]: item["data"] for item in documents if item["kind"] == "ConfigMap"}
    return pod, {item["name"]: item.get("value") for item in container["env"]}, container, maps


def test_the_outcome_consumer_verifies_evidence_with_the_keys_it_is_given(tmp_path) -> None:
    values = yaml.safe_load(read("values.yaml"))
    (tmp_path / "agent.pem").write_text(PEM)
    _, rendered = _render(
        tmp_path, values, "--set-file", "master.governance.verificationKeys.src-1=" + str(tmp_path / "agent.pem"),
        "--set", "master.governance.sourceKeys.src-2=src-1")
    pod, env, container, maps = _outcome_consumer(rendered)

    [volume] = [item for item in pod["spec"]["volumes"] if item["name"] == "governance-keys"]
    [mount] = [item for item in container["volumeMounts"] if item["name"] == "governance-keys"]
    assert json.loads(env["ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS"]) == {
        "src-1": mount["mountPath"] + "/src-1.pem"}
    assert json.loads(env["ARTIO_ORCHESTRA_GOVERNANCE_SOURCE_KEYS"]) == {"src-2": "src-1"}
    assert maps[volume["configMap"]["name"]]["src-1.pem"].strip() == PEM.strip()

    # A changed key is read only at start, so it must restart the pod.
    (tmp_path / "other").mkdir()
    values["master"]["governance"]["verificationKeys"] = {"src-1": PEM.replace("Gb9E", "Gb9F")}
    changed, *_ = _outcome_consumer(_render(tmp_path / "other", values)[1])
    assert changed["metadata"]["annotations"] != pod["metadata"]["annotations"]


@pytest.mark.parametrize("governance", ("absent", None, {}, {"verificationKeys": {}}))
def test_without_evidence_keys_the_outcome_consumer_is_as_it_was(tmp_path, governance) -> None:
    # "absent" is `helm upgrade --reuse-values` from any earlier chart.
    values = yaml.safe_load(
        (REPOSITORY_ROOT / "tests/fixtures/master-chart-values-v1.6.5.yaml").read_text(encoding="utf-8"))
    if governance != "absent":
        values["master"]["governance"] = governance
    pod, env, container, maps = _outcome_consumer(_render(tmp_path, values)[1])

    assert not any("GOVERNANCE" in name for name in env)
    assert "annotations" not in pod["metadata"]
    assert "governance-keys" not in json.dumps([pod["spec"], container, maps])


def test_the_first_keys_can_be_given_with_reused_values(tmp_path) -> None:
    values = yaml.safe_load(
        (REPOSITORY_ROOT / "tests/fixtures/master-chart-values-v1.6.5.yaml").read_text(encoding="utf-8"))
    (tmp_path / "agent.pem").write_text(PEM)
    _, env, _, _ = _outcome_consumer(_render(
        tmp_path, values, "--set-file", "master.governance.verificationKeys.src-1=" + str(tmp_path / "agent.pem"))[1])
    assert "src-1" in env["ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS"]
