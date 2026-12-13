"""Secrets come from files by default; the environment only when opted in."""

import logging
import os
import sys

import pytest

from artio_orchestra_agent.app import AgentSettings
from artio_orchestra_core import secretenv
from artio_orchestra_master.app import MasterSettings, main as master_main
from artio_orchestra_master.storage import postgres_dsn_from_environment

NAME = "ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD"


def write(tmp_path, value, mode=0o600, name="secret"):
    path = tmp_path / name
    path.write_text(value + "\n", encoding="utf-8")
    os.chmod(path, mode)
    return str(path)


def test_default_refuses_a_secret_in_the_environment_and_says_what_to_do() -> None:
    with pytest.raises(secretenv.EnvSecretRefused) as refused:
        secretenv.load(NAME, {NAME: "hunter2"})

    message = str(refused.value)
    assert NAME + " is set in the environment" in message
    assert NAME + "_FILE" in message
    assert "-allow-env-secrets" in message
    assert "ARTIO_ALLOW_ENV_SECRETS=1" in message
    assert "hunter2" not in message


def test_default_refusal_removes_the_variable_from_the_process(monkeypatch) -> None:
    monkeypatch.setenv(NAME, "hunter2")

    with pytest.raises(secretenv.EnvSecretRefused):
        secretenv.load(NAME)

    assert NAME not in os.environ


@pytest.mark.parametrize("value", ["1", "true", "TRUE", "yes", "on", "t"])
def test_environment_opt_in_allows_with_one_warning(value, caplog) -> None:
    environment = {NAME: "hunter2", secretenv.ALLOW_ENV: value}

    with caplog.at_level(logging.WARNING, logger="artio_orchestra.secrets"):
        assert secretenv.load(NAME, environment) == "hunter2"
        assert secretenv.load(NAME, environment) == "hunter2"

    warnings = [record.getMessage() for record in caplog.records]
    assert len(warnings) == 1
    assert NAME + "_FILE" in warnings[0]
    assert "-allow-env-secrets" in warnings[0]
    assert "hunter2" not in warnings[0]


def test_flag_opt_in_allows_and_takes_the_variable_out_of_the_environment(monkeypatch, caplog) -> None:
    monkeypatch.setenv(NAME, "hunter2")
    secretenv.configure(allow=True)

    with caplog.at_level(logging.WARNING, logger="artio_orchestra.secrets"):
        assert secretenv.load(NAME) == "hunter2"

    assert NAME not in os.environ
    # A second reader in the same process gets the same value.
    assert secretenv.load(NAME) == "hunter2"
    assert len(caplog.records) == 1


def test_file_wins_in_the_default_mode_without_a_warning(tmp_path, caplog) -> None:
    path = write(tmp_path, "hunter2")

    with caplog.at_level(logging.WARNING, logger="artio_orchestra.secrets"):
        assert secretenv.load(NAME, {NAME + "_FILE": path}) == "hunter2"

    assert caplog.records == []


def test_file_is_read_under_the_opt_in_too(tmp_path) -> None:
    path = write(tmp_path, "hunter2")

    assert secretenv.load(NAME, {NAME + "_FILE": path, secretenv.ALLOW_ENV: "1"}) == "hunter2"


def test_both_forms_are_refused_in_every_mode(tmp_path) -> None:
    path = write(tmp_path, "hunter2")
    for extra in ({}, {secretenv.ALLOW_ENV: "1"}):
        with pytest.raises(secretenv.SecretGivenTwice, match=NAME + "_FILE"):
            secretenv.load(NAME, {NAME: "other", NAME + "_FILE": path, **extra})


@pytest.mark.parametrize("require", [{secretenv.REQUIRE_ENV: "1"}, "flag"])
def test_require_wins_over_allow(require) -> None:
    environment = {NAME: "hunter2", secretenv.ALLOW_ENV: "1"}
    if require == "flag":
        secretenv.configure(allow=True, require=True)
    else:
        environment.update(require)

    with pytest.raises(secretenv.EnvSecretRefused, match="stricter setting wins"):
        secretenv.load(NAME, environment)


def test_require_alone_is_the_default_and_its_zero_does_not_opt_out() -> None:
    for value in ("1", "0"):
        with pytest.raises(secretenv.EnvSecretRefused):
            secretenv.load(NAME, {NAME: "hunter2", secretenv.REQUIRE_ENV: value})


@pytest.mark.parametrize("variable", [secretenv.ALLOW_ENV, secretenv.REQUIRE_ENV])
def test_an_unrecognisable_switch_is_an_error(variable) -> None:
    with pytest.raises(secretenv.SecretError, match=variable + "='maybe' is not a boolean"):
        secretenv.load(NAME, {NAME: "hunter2", variable: "maybe"})


@pytest.mark.skipif(sys.platform == "win32", reason="no POSIX modes")
def test_a_file_others_can_read_is_refused(tmp_path) -> None:
    path = write(tmp_path, "hunter2", mode=0o644)

    with pytest.raises(secretenv.SecretFilePermissions, match="0644"):
        secretenv.load(NAME, {NAME + "_FILE": path})


@pytest.mark.skipif(sys.platform == "win32", reason="no POSIX modes")
def test_group_read_is_accepted_only_for_this_process_s_own_group(tmp_path, monkeypatch) -> None:
    # The shape the kubelet gives a secret volume under the pod's fsGroup.
    path = write(tmp_path, "hunter2", mode=0o440)
    os.chown(path, -1, os.getegid())
    assert secretenv.load(NAME, {NAME + "_FILE": path}) == "hunter2"

    monkeypatch.setattr(secretenv, "_groups", lambda: set())
    with pytest.raises(secretenv.SecretFilePermissions):
        secretenv.load(NAME, {NAME + "_FILE": path})


def test_a_dsn_without_a_password_is_configuration() -> None:
    for dsn in (
        "postgresql://orchestra@db.internal/orchestra",
        "host=db.internal user=orchestra dbname=orchestra",
    ):
        assert secretenv.load("ARTIO_ORCHESTRA_POSTGRES_DSN", {"ARTIO_ORCHESTRA_POSTGRES_DSN": dsn}, dsn=True) == dsn
    for dsn in (
        "postgresql://orchestra:pw@db.internal/orchestra",
        "postgresql://db.internal/orchestra?password=pw",
        "host=db.internal password=pw",
        "host=db.internal password = pw",
        "postgresql://[bad",
    ):
        with pytest.raises(secretenv.EnvSecretRefused):
            secretenv.load("ARTIO_ORCHESTRA_POSTGRES_DSN", {"ARTIO_ORCHESTRA_POSTGRES_DSN": dsn}, dsn=True)


def test_master_dsn_with_a_password_must_come_from_a_file(tmp_path) -> None:
    dsn = "postgresql://orchestra:pw@db.internal/orchestra"
    with pytest.raises(secretenv.EnvSecretRefused, match="ARTIO_ORCHESTRA_POSTGRES_DSN_FILE"):
        postgres_dsn_from_environment({"ARTIO_ORCHESTRA_POSTGRES_DSN": dsn})
    assert postgres_dsn_from_environment(
        {"ARTIO_ORCHESTRA_POSTGRES_DSN_FILE": write(tmp_path, dsn)}
    ) == dsn


def _master(**extra):
    return {
        "ARTIO_ORCHESTRA_TENANT_ID": "xogta",
        "ARTIO_ORCHESTRA_REPOSITORY_ROOT": "/app",
        "ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS": "kafka.internal:9094",
        "ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME": "artio-orchestra-master",
        "ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION": "/ca.crt",
        "ARTIO_ORCHESTRA_KAFKA_SSL_CERTIFICATE_LOCATION": "/tls.crt",
        "ARTIO_ORCHESTRA_KAFKA_SSL_KEY_LOCATION": "/tls.key",
        "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://db.internal/orchestra",
        **extra,
    }


def test_master_kafka_password_follows_the_rules(tmp_path) -> None:
    with pytest.raises(secretenv.EnvSecretRefused, match=NAME + "_FILE"):
        MasterSettings.from_environment(_master(**{NAME: "pw"}))
    allowed = MasterSettings.from_environment(_master(**{NAME: "pw", secretenv.ALLOW_ENV: "1"}))
    assert allowed.kafka.sasl_password == "pw"
    from_file = MasterSettings.from_environment(_master(**{NAME + "_FILE": write(tmp_path, "pw")}))
    assert from_file.kafka.sasl_password == "pw"


def test_agent_journal_dsn_with_a_password_must_come_from_a_file(tmp_path) -> None:
    base = {
        "ARTIO_ORCHESTRA_AGENT_ID": "finance-agent-a",
        "ARTIO_ORCHESTRA_TENANT_ID": "xogta",
        "ARTIO_ORCHESTRA_PROJECT_ID": "finance",
        "ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF": "finance-child",
        "ARTIO_ORCHESTRA_REPOSITORY_ROOT": "/app",
        "ARTIO_ORCHESTRA_TRANSPORT": "postgres",
    }
    dsn = "postgresql://agent:pw@db.internal/bus"
    with pytest.raises(secretenv.EnvSecretRefused, match="ARTIO_ORCHESTRA_BUS_DATABASE_FILE"):
        AgentSettings.from_environment({**base, "ARTIO_ORCHESTRA_BUS_DATABASE": dsn})
    settings = AgentSettings.from_environment(
        {**base, "ARTIO_ORCHESTRA_BUS_DATABASE_FILE": write(tmp_path, dsn)}
    )
    assert settings.bus_database == dsn
    assert settings.journal_database == dsn


def test_master_command_line_accepts_the_switches(monkeypatch) -> None:
    import artio_orchestra_master.app as app

    seen = {}

    class Stop(Exception):
        pass

    def settings():
        seen["allowed"] = secretenv.environment_secrets_allowed({})
        raise Stop

    monkeypatch.setattr(app.MasterSettings, "from_environment", staticmethod(settings))
    with pytest.raises(Stop):
        master_main(["scheduler", "-allow-env-secrets"])
    assert seen["allowed"] is True
    with pytest.raises(Stop):
        master_main(["scheduler", "--allow-env-secrets", "--require-secret-files"])
    assert seen["allowed"] is False
