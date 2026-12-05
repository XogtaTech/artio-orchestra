from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]


def read(relative_path: str) -> str:
    return (REPOSITORY_ROOT / relative_path).read_text(encoding="utf-8")


def test_kind_profile_has_control_plane_and_worker() -> None:
    profile = read("deploy/smoke/kind/cluster.yaml")

    assert "kind: Cluster" in profile
    assert "name: artio-orchestra-smoke" in profile
    assert profile.count("role: control-plane") == 1
    assert profile.count("role: worker") == 1


def test_kind_kafka_values_keep_three_broker_durability_with_smoke_resources() -> None:
    values = read("deploy/smoke/kind/kafka-values.yaml")

    assert 'version: "3.8.0"' in values
    assert "replicas: 3" in values
    assert "replicationFactor: 3" in values
    assert "size: 1Gi" in values
    assert "enabled: false" in values
    assert "id: finance" in values


def test_kind_runner_executes_local_flow_and_fails_closed_for_missing_tools() -> None:
    runner = read("ci/smoke-kind.sh")

    assert "tests/integration/test_local_orchestration.py" in runner
    assert ".venv/bin/python" in runner
    assert "ARTIO_ORCHESTRA_RUN_KIND_SMOKE:-0" in runner
    assert "command -v kind" in runner
    assert "command -v kubectl" in runner
    assert "command -v helm" in runner
    assert "command -v docker" in runner
    assert "kind_node_image=kindest/node:v1.32.2" in runner
    assert 'kind create cluster --config deploy/smoke/kind/cluster.yaml --image "$kind_node_image"' in runner
    assert "kubectl wait --for=condition=Ready nodes" in runner
    assert "docker build -f master/Dockerfile" in runner
    assert "docker build -f agent/Dockerfile" in runner
    assert "kind load docker-image artio-orchestra-master:smoke artio-orchestra-agent:smoke" in runner
    assert "strimzi_version=0.45.0" in runner
    assert "strimzi/strimzi-kafka-operator" in runner
    assert "deployment/strimzi-cluster-operator" in runner
    assert "-f deploy/smoke/kind/kafka-values.yaml" in runner
    assert "--for=condition=Ready kafka/artio-orchestra" in runner
    assert "helm dependency build deploy/helm/master" in runner
    assert "helm dependency build deploy/helm/agent" in runner
    assert "helm lint deploy/helm/postgres" in runner


def test_kind_runner_materializes_only_ephemeral_credentials() -> None:
    runner = read("ci/smoke-kind.sh")

    # SCRAM passwords and the cluster CA come from the operators that own them.
    assert "wait_for_secret_key artio-orchestra-cluster-ca-cert" in runner
    assert "wait_for_secret_key artio-orchestra-master-xogta password" in runner
    assert "wait_for_secret_key finance-agent-a password" in runner
    assert "apply_kafka_secret artio-orchestra-master-kafka artio-orchestra-master-xogta" in runner
    assert "apply_kafka_secret artio-orchestra-agent-kafka finance-agent-a" in runner
    # The client keypair and database password are minted per run, never stored.
    assert "openssl req -x509" in runner
    assert "openssl rand -hex 16" in runner
    assert 'rm -rf "$work_dir"' in runner


def test_kind_runner_installs_service_set_and_asserts_broker_backed_run() -> None:
    runner = read("ci/smoke-kind.sh")

    assert "helm upgrade --install artio-orchestra-postgres deploy/helm/postgres" in runner
    assert "helm upgrade --install artio-orchestra-master deploy/helm/master" in runner
    assert "helm upgrade --install artio-orchestra-agent deploy/helm/agent" in runner
    assert "-f deploy/smoke/kind/postgres-values.yaml" in runner
    assert "-f deploy/smoke/kind/master-values.yaml" in runner
    assert "-f deploy/smoke/kind/agent-values.yaml" in runner
    assert "rollout status deployment/artio-orchestra-master-control" in runner
    assert "rollout status deployment/artio-orchestra-agent" in runner
    assert "service/artio-orchestra-master-api 18080:8080" in runner
    assert "ci/smoke_assert.py" in runner
    assert "one broker-backed run reached a terminal outcome" in runner


def test_kind_master_values_use_postgres_and_locally_built_images() -> None:
    values = read("deploy/smoke/kind/master-values.yaml")

    assert "secretName: artio-orchestra-master-postgres" in values
    assert "storageBackend" not in values
    assert "repository: artio-orchestra-master" in values
    assert "tag: smoke" in values
    assert "pullPolicy: Never" in values
    assert "bootstrapServers: artio-orchestra-kafka-bootstrap.artio-orchestra-smoke.svc:9093" in values
    # Airflow is not on the asserted path and must not be installed by the smoke.
    assert "enabled: false" in values


def test_kind_agent_values_bind_the_smoke_target_environment() -> None:
    values = read("deploy/smoke/kind/agent-values.yaml")

    assert "id: finance-agent-a" in values
    assert "projectId: finance" in values
    assert "- finance-k8s" in values
    assert "secretName: artio-orchestra-agent-kafka" in values
    assert "pullPolicy: Never" in values


def test_smoke_assertion_covers_the_whole_dispatch_path() -> None:
    assertion = read("ci/smoke_assert.py")

    assert "/health/ready" in assertion
    assert "child-airflows/health" in assertion
    assert "/environments" in assertion
    assert "/jobs" in assertion
    assert "/schedule" in assertion
    assert "/run-requests" in assertion
    assert "DISPATCHED" in assertion
    assert "TERMINAL_STATUSES" in assertion


def test_airflow_subcharts_are_conditional_but_installed_by_default() -> None:
    for chart in ("master", "agent"):
        assert "condition: airflow.enabled" in read("deploy/helm/{}/Chart.yaml".format(chart))
        assert "enabled: true" in read("deploy/helm/{}/values.yaml".format(chart))
