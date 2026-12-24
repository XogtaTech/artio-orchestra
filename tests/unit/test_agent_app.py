from datetime import datetime, timezone
from pathlib import Path

import pytest

from artio_orchestra_agent.app import AgentApplication, AgentSettings
from tests.secret_files import secret_file


def environment():
    return {
        "ARTIO_ORCHESTRA_AGENT_ID": "finance-agent-a",
        "ARTIO_ORCHESTRA_TENANT_ID": "xogta",
        "ARTIO_ORCHESTRA_PROJECT_ID": "finance",
        "ARTIO_ORCHESTRA_CHILD_AIRFLOW_REF": "finance-child",
        "ARTIO_ORCHESTRA_REPOSITORY_ROOT": "/app",
        "ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS": "kafka.artio-orchestra.internal:9094",
        "ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME": "finance-agent-a",
        "ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE": secret_file("mounted-secret"),
        "ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION": "/var/run/artio-orchestra/kafka/ca.crt",
        "ARTIO_ORCHESTRA_KAFKA_SSL_CERTIFICATE_LOCATION": "/var/run/artio-orchestra/kafka/tls.crt",
        "ARTIO_ORCHESTRA_KAFKA_SSL_KEY_LOCATION": "/var/run/artio-orchestra/kafka/tls.key",
        "ARTIO_ORCHESTRA_JOURNAL_DATABASE": "postgresql://journal.internal/finance-agent",
    }


def test_agent_settings_require_complete_secure_environment() -> None:
    settings = AgentSettings.from_environment(environment())

    assert settings.agent_id == "finance-agent-a"
    assert settings.repository_root == Path("/app")
    assert settings.child_airflow_ref == "finance-child"
    assert settings.heartbeat_seconds == 30.0
    assert settings.airflow_version == "3.2.2"
    assert settings.executor == "KubernetesExecutor"
    assert settings.triggerer_enabled is True
    assert settings.generic_dag_version == "1.0.0"
    assert settings.journal_database == "postgresql://journal.internal/finance-agent"
    assert settings.consumer_retry.max_attempts == 5
    assert settings.consumer_retry.base_backoff_seconds == 2
    assert settings.consumer_retry.max_backoff_seconds == 300
    assert settings.kafka.bootstrap_servers == "kafka.artio-orchestra.internal:9094"
    assert settings.kafka.sasl_username == "finance-agent-a"
    assert settings.kafka.ssl_key_location == "/var/run/artio-orchestra/kafka/tls.key"
    assert settings.governance_signing_key is None
    assert settings.governance_signing_key_id == "finance-agent-a"

    governed = environment()
    governed["ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY"] = "/var/run/artio-orchestra/evidence.key"
    governed["ARTIO_ORCHESTRA_GOVERNANCE_SIGNING_KEY_ID"] = "finance-agent-key-2"
    governed_settings = AgentSettings.from_environment(governed)
    assert governed_settings.governance_signing_key == Path(
        "/var/run/artio-orchestra/evidence.key"
    )
    assert governed_settings.governance_signing_key_id == "finance-agent-key-2"

    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_AGENT_ID"):
        AgentSettings.from_environment({})

    # The Agent keeps its journal only in PostgreSQL: on Kafka there is no
    # database without the journal DSN, and it refuses to start.
    invalid = environment()
    del invalid["ARTIO_ORCHESTRA_JOURNAL_DATABASE"]
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_JOURNAL_DATABASE is required"):
        AgentSettings.from_environment(invalid)

    invalid = environment()
    invalid["ARTIO_ORCHESTRA_CONSUMER_RETRY_MAX_ATTEMPTS"] = "0"
    with pytest.raises(ValueError, match="max attempts"):
        AgentSettings.from_environment(invalid)


def test_managed_runtime_settings_parse_and_build_clients(tmp_path: Path) -> None:
    values = environment()
    values["ARTIO_ORCHESTRA_MANAGED_RUNTIMES"] = "Lambda, glue , unknown-provider"
    values["ARTIO_ORCHESTRA_AGENT_LOG_DIRECTORY"] = str(tmp_path / "logs")

    settings = AgentSettings.from_environment(values)

    assert settings.managed_runtimes == ("lambda", "glue", "unknown-provider")
    assert settings.log_directory == tmp_path / "logs"

    from artio_orchestra_core import RuntimeType
    from artio_orchestra_agent.managed_wiring import build_managed_clients

    class FakeAws:
        def client(self, name):
            return {"client": name}

    built = build_managed_clients(
        ("lambda", "glue", "emr"),
        aws_client_factory=FakeAws(),
    )
    assert set(built) == {
        RuntimeType.LAMBDA,
        RuntimeType.GLUE,
        RuntimeType.EMR,
    }

    with pytest.raises(ValueError, match="unknown managed runtime"):
        build_managed_clients(("lambda", "unknown-provider"), aws_client_factory=FakeAws())

    with pytest.raises(ValueError, match="prebuilt"):
        build_managed_clients(("databricks",), aws_client_factory=FakeAws())


def test_agent_run_loop_stops_closes_and_marks_ready(tmp_path: Path) -> None:
    class Bus:
        closed = False

        def close(self):
            self.closed = True

    class Consumer:
        calls = 0

        def process_once(self):
            self.calls += 1
            application.stop()

    bus = Bus()
    consumer = Consumer()
    application = AgentApplication(
        AgentSettings.from_environment(environment()),
        bus=bus,
        consumer=consumer,
        ready_file=tmp_path / "ready",
    )

    application.run()
    application.close()

    assert consumer.calls == 1
    assert bus.closed is True
    assert (tmp_path / "ready").exists()


def test_agent_drains_a_journal_backlog_and_returns_early_while_any_is_left(monkeypatch) -> None:
    class Bus:
        def close(self):
            pass

    class Consumer:
        def process_once(self):
            application.stop()

    class Journal:
        def __init__(self, overdue):
            self.overdue, self.batches = overdue, []

        def purge_completed(self, before, limit):
            count = min(limit, self.overdue)
            self.overdue -= count
            self.batches.append(count)
            return count

    clock = iter(range(1000))
    monkeypatch.setattr("artio_orchestra_core.retention.monotonic", lambda: next(clock) * 0.4)
    journal = Journal(45)
    application = AgentApplication(
        AgentSettings.from_environment(
            {**environment(), "ARTIO_ORCHESTRA_RETENTION_BATCH_SIZE": "10"}),
        bus=Bus(), consumer=Consumer(), execution_store=journal, monotonic_clock=lambda: 10.0,
    )

    def seconds_to_next_purge():
        application._running, application._next_retention = True, datetime.now(timezone.utc)
        started = application._next_retention
        application.run()
        return (application._next_retention - started).total_seconds()

    assert seconds_to_next_purge() == pytest.approx(10, abs=5)
    assert journal.batches == [10, 10, 10]
    assert seconds_to_next_purge() == pytest.approx(3600, abs=5)
    assert journal.batches == [10, 10, 10, 10, 5]


def test_agent_run_loop_publishes_startup_heartbeat() -> None:
    class Bus:
        def close(self):
            pass

    class Consumer:
        def process_once(self):
            application.stop()

    class HeartbeatReporter:
        calls = 0

        def publish(self):
            self.calls += 1

    heartbeat = HeartbeatReporter()
    application = AgentApplication(
        AgentSettings.from_environment(environment()),
        bus=Bus(),
        consumer=Consumer(),
        heartbeat_reporter=heartbeat,
        monotonic_clock=lambda: 10.0,
    )

    application.run()

    assert heartbeat.calls == 1


def test_agent_postgres_transport_selects_database_bus(monkeypatch) -> None:
    from artio_orchestra_kafka.kafka_bus import KafkaBus
    from artio_orchestra_kafka.postgres_bus import PostgresBus
    from artio_orchestra_agent.app import _bus_for

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, statement, parameters=None):
            pass

        def fetchone(self):
            return None

    class FakeConnection:
        closed = False

        def cursor(self):
            return FakeCursor()

        def close(self):
            self.closed = True

    monkeypatch.setattr(PostgresBus, "_open", lambda self: FakeConnection())
    monkeypatch.setattr(KafkaBus, "from_config", staticmethod(lambda config: "kafka-bus"))

    values = environment()
    values["ARTIO_ORCHESTRA_TRANSPORT"] = "postgres"
    values["ARTIO_ORCHESTRA_BUS_DATABASE"] = "postgresql://bus.internal/artio-orchestra"
    del values["ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS"]
    del values["ARTIO_ORCHESTRA_JOURNAL_DATABASE"]
    settings = AgentSettings.from_environment(values)

    assert settings.transport == "postgres"
    assert settings.bus_database == "postgresql://bus.internal/artio-orchestra"
    # Without a journal of its own the Agent keeps it in the bus database.
    assert settings.journal_database == "postgresql://bus.internal/artio-orchestra"
    assert settings.kafka is None
    assert isinstance(_bus_for(settings), PostgresBus)
    bus = _bus_for(settings)
    bus.close()

    invalid = dict(values)
    del invalid["ARTIO_ORCHESTRA_BUS_DATABASE"]
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_BUS_DATABASE"):
        AgentSettings.from_environment(invalid)

    kafka_settings = AgentSettings.from_environment(environment())
    assert kafka_settings.transport == "kafka"
    assert kafka_settings.kafka is not None
    assert _bus_for(kafka_settings) == "kafka-bus"

    invalid = dict(environment())
    invalid["ARTIO_ORCHESTRA_TRANSPORT"] = "sqs"
    with pytest.raises(ValueError, match="kafka or postgres"):
        AgentSettings.from_environment(invalid)


@pytest.mark.parametrize("fault,survives", ((None, True), (RuntimeError, False)))
def test_an_agent_goes_on_without_a_heartbeat_topic_and_stops_without_a_broker(fault, survives) -> None:
    from artio_orchestra_kafka.kafka_bus import TopicNotAvailable

    class Bus:
        def close(self):
            pass

    class Consumer:
        polled = 0

        def process_once(self):
            self.polled += 1
            application.stop()

    class HeartbeatReporter:
        def publish(self):
            raise (fault or TopicNotAvailable)("Kafka delivery failed")

    consumer = Consumer()
    application = AgentApplication(
        AgentSettings.from_environment(environment()), bus=Bus(), consumer=consumer,
        heartbeat_reporter=HeartbeatReporter(), monotonic_clock=lambda: 10.0)
    if survives:
        application.run()
    else:
        with pytest.raises(RuntimeError):
            application.run()
    assert consumer.polled == int(survives)
