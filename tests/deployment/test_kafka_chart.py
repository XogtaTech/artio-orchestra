import json
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
CHART_ROOT = REPOSITORY_ROOT / "deploy/helm/kafka"


def read(relative_path: str) -> str:
    return (CHART_ROOT / relative_path).read_text(encoding="utf-8")


def test_chart_uses_kraft_durable_storage_and_secure_listeners() -> None:
    cluster = read("templates/cluster.yaml")

    assert "kind: KafkaNodePool" in cluster
    assert "strimzi.io/kraft: enabled" in cluster
    assert "type: persistent-claim" in cluster
    assert "deleteClaim: false" in cluster
    assert cluster.count("tls: true") == 2
    assert cluster.count("type: scram-sha-512") == 2
    assert "auto.create.topics.enable: false" in cluster
    assert "type: simple" in cluster


def test_topics_match_the_transport_naming_contract() -> None:
    topics = read("templates/topics.yaml")

    assert "topicName: artio-orchestra.{{ $tenant.id }}.{{ $project.id }}.work.dispatch" in topics
    assert "topicName: artio-orchestra.{{ $tenant.id }}.{{ $project.id }}.control" in topics
    assert "topicName: artio-orchestra.{{ $tenant.id }}.outcomes" in topics
    assert "topicName: artio-orchestra.{{ $tenant.id }}.child-heartbeats" in topics
    assert "topicName: artio-orchestra.{{ $tenant.id }}.dead-letter" in topics
    assert "retention.ms: {{ $.Values.topics.work.retentionMs }}" in topics
    assert "retention.ms: {{ $.Values.topics.control.retentionMs }}" in topics
    assert "retention.ms: {{ $.Values.topics.outcomes.retentionMs }}" in topics
    assert "retention.ms: {{ $.Values.topics.heartbeats.retentionMs }}" in topics
    assert "retention.ms: {{ $.Values.topics.deadLetters.retentionMs }}" in topics


def test_agent_master_and_dead_letter_acls_are_literal_and_directionally_scoped() -> None:
    users = read("templates/users.yaml")

    assert "name: {{ $project.agentId }}" in users
    assert "operations: [Read, Describe]" in users
    assert "operations: [Write, Describe]" in users
    assert "name: artio-orchestra.{{ $tenant.id }}.child-heartbeats" in users
    assert "name: artio-orchestra-master-heartbeats" in users
    assert "name: artio-orchestra.{{ $tenant.id }}.{{ $project.id }}.control" in users
    assert "name: artio-orchestra-agent-{{ $project.agentId }}-control" in users
    assert "name: artio-orchestra-dead-letter-operator-{{ $tenant.id }}" in users
    assert "name: artio-orchestra-dead-letter-operator-inspect" in users
    assert "name: artio-orchestra-dead-letter-operator-replay" in users
    assert users.count("name: artio-orchestra.{{ $tenant.id }}.dead-letter") == 3
    assert users.count("patternType: literal") == 21
    assert "patternType: prefix" not in users
    assert "operations: [All]" not in users


def test_values_schema_requires_high_availability_and_safe_ids() -> None:
    schema = json.loads(read("values.schema.json"))

    assert schema["$schema"] == "http://json-schema.org/draft-07/schema#"
    assert schema["properties"]["kafka"]["properties"]["replicas"]["minimum"] == 3
    assert schema["properties"]["topics"]["properties"]["replicationFactor"]["minimum"] == 3
    assert "heartbeats" in schema["properties"]["topics"]["required"]
    assert "deadLetters" in schema["properties"]["topics"]["required"]
    assert schema["definitions"]["id"]["pattern"].startswith("^")


def test_chart_values_contain_no_credentials() -> None:
    values = (read("values.yaml") + read("values.example.yaml")).lower()

    for forbidden in ("password:", "privatekey:", "sasl_password", "clientsecret:"):
        assert forbidden not in values
