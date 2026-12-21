"""Chart wiring for the identity exchange: off by default, profiles in a
ConfigMap, the signing key only where tokens are minted, the public keys only
where they are published."""

import json
import re
from pathlib import Path


REPOSITORY_ROOT = Path(__file__).parents[2]
MASTER = REPOSITORY_ROOT / "deploy/helm/master"
AGENT = REPOSITORY_ROOT / "deploy/helm/agent"


def read(path: Path) -> str:
    return path.read_text(encoding="utf-8")


def container(template: str, name: str) -> str:
    """The text of one container in a pod template, up to the next one."""
    start = template.index("- name: {}\n".format(name))
    following = re.search(r"\n        - name: |\n      volumes:", template[start + 1:])
    return template[start: start + 1 + following.start()] if following else template[start:]


def test_master_exchange_is_off_by_default():
    values = read(MASTER / "values.yaml")

    assert "identityExchange:\n    enabled: false\n    # name -> profile" in values
    assert "profiles: {}" in values
    assert 'url: ""' in values


def test_signing_key_reaches_only_the_dispatching_containers():
    control = read(MASTER / "templates/control-plane.yaml")
    outcome = read(MASTER / "templates/outcome-consumer.yaml")
    helpers = read(MASTER / "templates/_helpers.tpl")

    assert "identityExchangeDispatchEnv" in container(control, "scheduler")
    assert "identityExchangeDispatchMounts" in container(control, "scheduler")
    assert "identityExchangeDispatchEnv" in outcome
    assert "identityExchangeDispatchMounts" in outcome
    api = container(control, "api")
    assert "identityExchangeDispatch" not in api
    assert "identityExchangeApiEnv" in api and "identityExchangeApiMounts" in api
    notification = container(control, "notification-delivery")
    assert "identityExchange" not in notification
    # The API is given the public key bundle, never the signing key.
    api_mounts = helpers.split('define "artio-orchestra-master.identityExchangeApiMounts"')[1].split("end -}}")[0]
    assert "identity-issuer-public" in api_mounts and "signing" not in api_mounts
    assert "defaultMode: 0400" in helpers


def test_profiles_are_a_configmap_not_a_secret():
    template = read(MASTER / "templates/identity-exchange.yaml")

    assert "kind: ConfigMap" in template
    assert 'dict "profiles" .Values.master.identityExchange.profiles | toJson' in template


def test_master_schema_constrains_profiles_and_issuer():
    schema = json.loads(read(MASTER / "values.schema.json"))
    exchange = schema["properties"]["master"]["properties"]["identityExchange"]

    profile = exchange["properties"]["profiles"]["additionalProperties"]
    assert profile["properties"]["provider"]["enum"] == ["aws", "gcp", "azure", "artio-vault"]
    assert profile["properties"]["environments"]["minItems"] == 1
    assert {"if": {"properties": {"provider": {"const": "aws"}}}, "then": {"required": ["role_arn"]}} in profile["allOf"]
    url = re.compile(exchange["properties"]["issuer"]["properties"]["url"]["pattern"])
    assert url.match("https://orchestra.example.com/oidc")
    assert url.match("")
    assert not url.match("https://orchestra.example.com/")
    assert not url.match("http://orchestra.example.com")
    assert exchange["allOf"][0]["then"]["properties"]["profiles"]["minProperties"] == 1


def test_agent_exchange_uses_the_memory_backed_credentials_volume():
    values = read(AGENT / "values.yaml")
    deployment = read(AGENT / "templates/agent-deployment.yaml")
    schema = json.loads(read(AGENT / "values.schema.json"))

    assert "identityExchange:\n    enabled: false" in values
    assert "ARTIO_ORCHESTRA_IDENTITY_EXCHANGE_DIRECTORY\n              value: /var/run/artio-orchestra/runtime-credentials/cloud" in deployment
    assert "medium: Memory" in deployment
    assert "serviceAccountToken:" in deployment
    endpoint = re.compile(schema["properties"]["agent"]["properties"]["identityExchange"]["properties"][
        "allowedEndpoints"]["items"]["pattern"])
    assert endpoint.match("https://sts.vpce-1.sts.eu-west-1.vpce.amazonaws.com")
    assert endpoint.match("http://127.0.0.1:8443")
    assert not endpoint.match("http://sts.internal")
    assert not endpoint.match("https://sts.amazonaws.com/path")


def test_agent_verifies_tokens_with_the_issuer_public_keys_only():
    values = read(AGENT / "values.yaml")
    deployment = read(AGENT / "templates/agent-deployment.yaml")
    schema = json.loads(read(AGENT / "values.schema.json"))

    assert "ARTIO_ORCHESTRA_IDENTITY_ISSUER_URL" in deployment
    assert "ARTIO_ORCHESTRA_IDENTITY_ISSUER_PUBLIC_KEYS_FILE" in deployment
    assert "publicKeysKey: public-keys.pem" in values
    # Only the public bundle is projected from the Secret: never a signing key.
    assert "- key: {{ .Values.agent.identityExchange.issuer.publicKeysKey }}" in deployment
    assert "signing" not in deployment.split("identity-issuer-public-keys\n          secret:")[1].split("{{- end }}")[0]
    issuer = schema["properties"]["agent"]["properties"]["identityExchange"]["properties"]["issuer"]
    url = re.compile(issuer["properties"]["url"]["pattern"])
    assert url.match("https://orchestra.example.com/oidc") and url.match("")
    assert not url.match("http://orchestra.example.com/oidc")
    assert not url.match("https://orchestra.example.com/oidc/")
