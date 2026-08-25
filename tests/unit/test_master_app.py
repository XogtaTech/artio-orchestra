from datetime import datetime, timezone
from pathlib import Path

import pytest

from raaga_kafka.kafka_bus import KafkaBus
from raaga_kafka.postgres_bus import PostgresBus
from raaga_master.app import (
    MasterSettings,
    NotificationDeliveryApplication,
    NotificationDeliverySettings,
    OutcomeConsumerApplication,
    SchedulerApplication,
    _bus_for,
)


def environment():
    return {
        "RAAGA_TENANT_ID": "xogta",
        "RAAGA_REPOSITORY_ROOT": "/app",
        "RAAGA_KAFKA_BOOTSTRAP_SERVERS": "kafka.raaga.internal:9094",
        "RAAGA_KAFKA_SASL_USERNAME": "raaga-master-xogta",
        "RAAGA_KAFKA_SASL_PASSWORD": "mounted-secret",
        "RAAGA_KAFKA_SSL_CA_LOCATION": "/var/run/raaga/kafka/ca.crt",
        "RAAGA_KAFKA_SSL_CERTIFICATE_LOCATION": "/var/run/raaga/kafka/tls.crt",
        "RAAGA_KAFKA_SSL_KEY_LOCATION": "/var/run/raaga/kafka/tls.key",
    }


def test_master_settings_require_secure_kafka_environment() -> None:
    settings = MasterSettings.from_environment(environment())

    assert settings.tenant_id == "xogta"
    assert settings.repository_root == Path("/app")
    assert settings.kafka.client_id == "raaga-master"
    assert settings.state_database == Path("/var/lib/raaga/master.db")
    assert settings.scheduler_poll_seconds == 15.0
    assert settings.scheduler_max_catchup_dispatches == 100
    assert settings.scheduler_max_catchup_minutes == 10080
    assert settings.scheduler_leader_lease_seconds == 60
    assert settings.scheduler_leader_id
    assert settings.consumer_retry.max_attempts == 5
    assert settings.consumer_retry.base_backoff_seconds == 2
    assert settings.consumer_retry.max_backoff_seconds == 300
    assert settings.registry_postgres_dsn is None
    assert settings.storage_backend == "sqlite"
    assert settings.governance_verification_keys is None
    assert settings.trend_database is None

    trended = environment()
    trended["RAAGA_TREND_DATABASE"] = "/var/lib/raaga/trends.db"
    trend_settings = MasterSettings.from_environment(trended)
    assert trend_settings.trend_database == Path("/var/lib/raaga/trends.db")
    assert trend_settings.trend_database != trend_settings.state_database

    governed = environment()
    governed["RAAGA_GOVERNANCE_VERIFICATION_KEYS"] = (
        '{"finance-agent-key-2":"/var/run/raaga/finance-agent.pub"}'
    )
    governed["RAAGA_GOVERNANCE_SOURCE_KEYS"] = (
        '{"finance-agent-a":"finance-agent-key-2"}'
    )
    governed_settings = MasterSettings.from_environment(governed)
    assert governed_settings.governance_verification_keys == {
        "finance-agent-key-2": Path("/var/run/raaga/finance-agent.pub")
    }
    assert governed_settings.governance_source_keys == {
        "finance-agent-a": "finance-agent-key-2"
    }

    configured = environment()
    configured["RAAGA_REGISTRY_POSTGRES_DSN"] = "postgresql://registry.internal/raaga"
    assert (
        MasterSettings.from_environment(configured).registry_postgres_dsn
        == "postgresql://registry.internal/raaga"
    )
    assert MasterSettings.from_environment(configured).storage_backend == "split"

    invalid = environment()
    invalid["RAAGA_MASTER_STORAGE_BACKEND"] = "postgres"
    invalid["RAAGA_REGISTRY_POSTGRES_DSN"] = "postgresql://registry.internal/raaga"
    postgres = MasterSettings.from_environment(invalid)
    assert postgres.storage_backend == "postgres"
    assert postgres.registry_postgres_dsn == "postgresql://registry.internal/raaga"

    invalid = environment()
    invalid["RAAGA_MASTER_STORAGE_BACKEND"] = "sqlite"
    invalid["RAAGA_REGISTRY_POSTGRES_DSN"] = "postgresql://registry.internal/raaga"
    with pytest.raises(ValueError, match="requires split storage"):
        MasterSettings.from_environment(invalid)

    with pytest.raises(ValueError, match="RAAGA_TENANT_ID"):
        MasterSettings.from_environment({})

    invalid = environment()
    invalid["RAAGA_SCHEDULER_POLL_SECONDS"] = "0"
    with pytest.raises(ValueError, match="must be positive"):        MasterSettings.from_environment(invalid)

    invalid = environment()
    invalid["RAAGA_SCHEDULER_MAX_CATCHUP_DISPATCHES"] = "0"
    with pytest.raises(ValueError, match="catch-up limits"):
        MasterSettings.from_environment(invalid)

    invalid = environment()
    invalid["RAAGA_SCHEDULER_LEADER_LEASE_SECONDS"] = "0"
    with pytest.raises(ValueError, match="catch-up limits"):
        MasterSettings.from_environment(invalid)


def test_outcome_application_stops_and_closes_boundaries() -> None:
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
    application = OutcomeConsumerApplication(
        MasterSettings.from_environment(environment()),
        bus=bus,
        consumer=consumer,
    )

    application.run()
    application.close()

    assert consumer.calls == 1
    assert bus.closed is True


def test_outcome_application_processes_heartbeat_channel() -> None:
    class Bus:
        def close(self):
            pass

    class OutcomeConsumer:
        def process_once(self):
            pass

    class HeartbeatConsumer:
        calls = 0

        def process_once(self):
            self.calls += 1
            application.stop()

    heartbeat = HeartbeatConsumer()
    application = OutcomeConsumerApplication(
        MasterSettings.from_environment(environment()),
        bus=Bus(),
        consumer=OutcomeConsumer(),
        heartbeat_consumer=heartbeat,
    )

    application.run()

    assert heartbeat.calls == 1


def test_scheduler_application_stops_after_cycle_closes_and_marks_ready(tmp_path: Path) -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)

    class Loop:
        calls = []

        def run_once(self, evaluated_at):
            self.calls.append(evaluated_at)
            application.stop()

    class Closeable:
        closed = False

        def close(self):
            self.closed = True

    loop = Loop()
    closeable = Closeable()
    application = SchedulerApplication(
        MasterSettings.from_environment(environment()),
        scheduler_loop=loop,
        closeables=(closeable,),
        clock=lambda: at,
        ready_file=tmp_path / "ready",
    )

    application.run()
    application.close()

    assert loop.calls == [at]
    assert closeable.closed is True
    assert (tmp_path / "ready").exists()


def test_notification_delivery_settings_are_independent_of_kafka() -> None:
    settings = NotificationDeliverySettings.from_environment({
        "RAAGA_NOTIFICATION_WEBHOOKS": '{"finance-ops":"https://hooks.example.test/raaga"}',
    })

    assert settings.endpoints == {"finance-ops": "https://hooks.example.test/raaga"}
    assert settings.state_database == Path("/var/lib/raaga/master.db")
    assert settings.storage_backend == "sqlite"
    assert settings.registry_postgres_dsn is None
    assert settings.batch_size == 100

    postgres = NotificationDeliverySettings.from_environment({
        "RAAGA_NOTIFICATION_WEBHOOKS": '{"finance-ops":"https://hooks.example.test/raaga"}',
        "RAAGA_MASTER_STORAGE_BACKEND": "postgres",
        "RAAGA_REGISTRY_POSTGRES_DSN": "postgresql://database/raaga",
    })
    assert postgres.storage_backend == "postgres"
    assert postgres.registry_postgres_dsn == "postgresql://database/raaga"

    with pytest.raises(ValueError, match="RAAGA_NOTIFICATION_WEBHOOKS"):
        NotificationDeliverySettings.from_environment({})


def test_notification_delivery_settings_accept_typed_routes() -> None:
    settings = NotificationDeliverySettings.from_environment({
        "RAAGA_NOTIFICATION_WEBHOOKS": (
            '{"finance-pager":{"type":"pagerduty",'
            '"url":"https://events.pagerduty.test/v2/enqueue",'
            '"routing_key":"route-key"}}'
        ),
        "RAAGA_STATE_DATABASE": ":memory:",
    })

    assert settings.endpoints["finance-pager"]["type"] == "pagerduty"

    with pytest.raises(ValueError, match="requires routing_key"):
        NotificationDeliverySettings.from_environment({
            "RAAGA_NOTIFICATION_WEBHOOKS": (
                '{"finance-pager":{"type":"pagerduty",'
                '"url":"https://events.pagerduty.test/v2/enqueue"}}'
            ),
            "RAAGA_STATE_DATABASE": ":memory:",
        })


def test_notification_delivery_application_stops_after_cycle_and_closes_boundaries() -> None:
    at = datetime(2026, 7, 31, 13, 0, tzinfo=timezone.utc)

    class Worker:
        calls = []

        def run_once(self, attempted_at, limit):
            self.calls.append((attempted_at, limit))
            application.stop()

    class Closeable:
        closed = False

        def close(self):
            self.closed = True

    worker = Worker()
    closeable = Closeable()
    settings = NotificationDeliverySettings.from_environment({
        "RAAGA_NOTIFICATION_WEBHOOKS": '{"ops":"https://hooks.example.test/raaga"}',
        "RAAGA_NOTIFICATION_BATCH_SIZE": "25",
    })
    application = NotificationDeliveryApplication(
        settings,
        worker=worker,
        closeables=(closeable,),
        clock=lambda: at,
    )

    application.run()
    application.close()

    assert worker.calls == [(at, 25)]
    assert closeable.closed is True


def test_postgres_transport_selects_database_bus_and_skips_kafka(monkeypatch) -> None:
    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, statement, parameters=None):
            pass

    class FakeConnection:
        closed = False

        def cursor(self):
            return FakeCursor()

        def close(self):
            self.closed = True

    monkeypatch.setattr(PostgresBus, "_open", lambda self: FakeConnection())

    def fake_kafka_bus(config):
        return "kafka-bus"

    monkeypatch.setattr(KafkaBus, "from_config", staticmethod(fake_kafka_bus))

    postgres_environment = {
        "RAAGA_TENANT_ID": "xogta",
        "RAAGA_REPOSITORY_ROOT": "/app",
        "RAAGA_TRANSPORT": "postgres",
        "RAAGA_BUS_DATABASE": "postgresql://bus.internal/raaga",
    }
    settings = MasterSettings.from_environment(postgres_environment)

    assert settings.transport == "postgres"
    assert settings.bus_database == "postgresql://bus.internal/raaga"
    assert settings.kafka is None

    bus = _bus_for(settings)
    assert isinstance(bus, PostgresBus)
    bus.close()

    kafka_settings = MasterSettings.from_environment(environment())
    assert kafka_settings.transport == "kafka"
    assert kafka_settings.kafka is not None
    assert _bus_for(kafka_settings) == "kafka-bus"

    invalid = dict(postgres_environment)
    del invalid["RAAGA_BUS_DATABASE"]
    with pytest.raises(ValueError, match="RAAGA_BUS_DATABASE"):
        MasterSettings.from_environment(invalid)

    invalid = dict(postgres_environment)
    invalid["RAAGA_TRANSPORT"] = "rabbitmq"
    with pytest.raises(ValueError, match="kafka or postgres"):
        MasterSettings.from_environment(invalid)


def test_outcome_consumer_runs_on_postgres_bus_end_to_end(tmp_path) -> None:
    import os

    from raaga_kafka.postgres_bus import PostgresBus

    dsn = os.environ.get("RAAGA_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("RAAGA_TEST_POSTGRES_DSN is not configured")

    connection = __import__("psycopg").connect(dsn, autocommit=True)
    with connection.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS raaga_bus_messages")
        cursor.execute("DROP TABLE IF EXISTS raaga_bus_offsets")
        cursor.execute("DROP TABLE IF EXISTS raaga_bus_leases")
    connection.close()

    settings = MasterSettings.from_environment({
        "RAAGA_TENANT_ID": "xogta",
        "RAAGA_REPOSITORY_ROOT": "/app",
        "RAAGA_TRANSPORT": "postgres",
        "RAAGA_BUS_DATABASE": dsn,
    })
    bus = PostgresBus(dsn, idle_pause_seconds=0.0)
    published = []

    class Consumer:
        def process_once(self):
            record = bus.poll("raaga.xogta.outcomes", "raaga-master")
            if record is not None:
                published.append(record)
                bus.acknowledge(record, "raaga-master")
            else:
                application.stop()

    application = OutcomeConsumerApplication(settings, bus=bus, consumer=Consumer())
    bus.publish("raaga.xogta.outcomes", "run-1", b"payload")
    application.run()
    application.close()

    assert [record.value for record in published] == [b"payload"]
