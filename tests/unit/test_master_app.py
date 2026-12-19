from datetime import datetime, timezone
from pathlib import Path

import pytest

from artio_orchestra_kafka.kafka_bus import KafkaBus
from artio_orchestra_kafka.postgres_bus import PostgresBus
from artio_orchestra_master.app import (
    MasterSettings,
    NotificationDeliveryApplication,
    NotificationDeliverySettings,
    OutcomeConsumerApplication,
    SchedulerApplication,
    _bus_for,
)
from tests.secret_files import secret_file


def environment():
    return {
        "ARTIO_ORCHESTRA_TENANT_ID": "xogta",
        "ARTIO_ORCHESTRA_REPOSITORY_ROOT": "/app",
        "ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS": "kafka.artio-orchestra.internal:9094",
        "ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME": "artio-orchestra-master-xogta",
        "ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD_FILE": secret_file("mounted-secret"),
        "ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION": "/var/run/artio-orchestra/kafka/ca.crt",
        "ARTIO_ORCHESTRA_KAFKA_SSL_CERTIFICATE_LOCATION": "/var/run/artio-orchestra/kafka/tls.crt",
        "ARTIO_ORCHESTRA_KAFKA_SSL_KEY_LOCATION": "/var/run/artio-orchestra/kafka/tls.key",
        "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra",
    }


def test_master_settings_require_secure_kafka_environment() -> None:
    settings = MasterSettings.from_environment(environment())

    assert settings.tenant_id == "xogta"
    assert settings.repository_root == Path("/app")
    assert settings.kafka.client_id == "artio-orchestra-master"
    assert settings.postgres_dsn == "postgresql://database/artio-orchestra"
    assert settings.scheduler_poll_seconds == 15.0
    assert settings.scheduler_max_catchup_dispatches == 100
    assert settings.scheduler_max_catchup_minutes == 10080
    assert settings.scheduler_leader_lease_seconds == 60
    assert settings.scheduler_leader_id
    assert settings.consumer_retry.max_attempts == 5
    assert settings.consumer_retry.base_backoff_seconds == 2
    assert settings.consumer_retry.max_backoff_seconds == 300
    assert settings.governance_verification_keys is None

    # A trend file used to be its own setting; trends now live in PostgreSQL
    # with everything else, and the old setting is refused, not ignored.
    trended = environment()
    trended["ARTIO_ORCHESTRA_TREND_DATABASE"] = "/var/lib/artio-orchestra/trends.db"
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_TREND_DATABASE"):
        MasterSettings.from_environment(trended)

    governed = environment()
    governed["ARTIO_ORCHESTRA_GOVERNANCE_VERIFICATION_KEYS"] = (
        '{"finance-agent-key-2":"/var/run/artio-orchestra/finance-agent.pub"}'
    )
    governed["ARTIO_ORCHESTRA_GOVERNANCE_SOURCE_KEYS"] = (
        '{"finance-agent-a":"finance-agent-key-2"}'
    )
    governed_settings = MasterSettings.from_environment(governed)
    assert governed_settings.governance_verification_keys == {
        "finance-agent-key-2": Path("/var/run/artio-orchestra/finance-agent.pub")
    }
    assert governed_settings.governance_source_keys == {
        "finance-agent-a": "finance-agent-key-2"
    }

    legacy = environment()
    del legacy["ARTIO_ORCHESTRA_POSTGRES_DSN"]
    legacy["ARTIO_ORCHESTRA_REGISTRY_POSTGRES_DSN"] = "postgresql://registry.internal/artio-orchestra"
    assert (
        MasterSettings.from_environment(legacy).postgres_dsn
        == "postgresql://registry.internal/artio-orchestra"
    )

    invalid = environment()
    del invalid["ARTIO_ORCHESTRA_POSTGRES_DSN"]
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_POSTGRES_DSN is required"):
        MasterSettings.from_environment(invalid)

    invalid = environment()
    invalid["ARTIO_ORCHESTRA_STATE_DATABASE"] = "/var/lib/artio-orchestra/master.db"
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_STATE_DATABASE"):
        MasterSettings.from_environment(invalid)

    invalid = environment()
    invalid["ARTIO_ORCHESTRA_MASTER_STORAGE_BACKEND"] = "sqlite"
    with pytest.raises(ValueError, match="no longer supported"):
        MasterSettings.from_environment(invalid)

    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_TENANT_ID"):
        MasterSettings.from_environment(
            {"ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra"}
        )

    invalid = environment()
    invalid["ARTIO_ORCHESTRA_SCHEDULER_POLL_SECONDS"] = "0"
    with pytest.raises(ValueError, match="must be positive"):        MasterSettings.from_environment(invalid)

    invalid = environment()
    invalid["ARTIO_ORCHESTRA_SCHEDULER_MAX_CATCHUP_DISPATCHES"] = "0"
    with pytest.raises(ValueError, match="catch-up limits"):
        MasterSettings.from_environment(invalid)

    invalid = environment()
    invalid["ARTIO_ORCHESTRA_SCHEDULER_LEADER_LEASE_SECONDS"] = "0"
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


def test_scheduler_runs_retention_only_while_it_holds_the_coordinator_lease(tmp_path) -> None:
    at = datetime(2026, 12, 5, 9, 0, tzinfo=timezone.utc)

    class Assignment:
        def __init__(self, coordinator):
            self.coordinator = coordinator

    class Partitioner:
        def __init__(self, coordinator):
            self.coordinator = coordinator

        def assign(self, now):
            return Assignment(self.coordinator)

    class Loop:
        def __init__(self):
            self.assignments = []

        def run_once(self, now, assignment):
            self.assignments.append(assignment)
            application.stop()

    class Retention:
        purge_interval_seconds = 3600

        def __init__(self):
            self.runs = 0

        def run_once(self, now):
            self.runs += 1

    for coordinator in (False, True):
        loop, retention = Loop(), Retention()
        application = SchedulerApplication(
            MasterSettings.from_environment(environment()),
            scheduler_loop=loop,
            clock=lambda: at,
            retention_coordinator=retention,
            ready_file=tmp_path / "ready",
            partitioner=Partitioner(coordinator),
        )
        application.run()

        assert loop.assignments[0].coordinator is coordinator
        assert retention.runs == (1 if coordinator else 0)


def test_notification_delivery_settings_are_independent_of_kafka() -> None:
    settings = NotificationDeliverySettings.from_environment({
        "ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS_FILE": secret_file('{"finance-ops":"https://hooks.example.test/artio-orchestra"}'),
        "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra",
    })

    assert settings.endpoints == {"finance-ops": "https://hooks.example.test/artio-orchestra"}
    assert settings.postgres_dsn == "postgresql://database/artio-orchestra"
    assert settings.batch_size == 100

    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_POSTGRES_DSN is required"):
        NotificationDeliverySettings.from_environment({
            "ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS_FILE": secret_file('{"finance-ops":"https://hooks.example.test/artio-orchestra"}'),
        })

    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS"):
        NotificationDeliverySettings.from_environment({})


def test_notification_delivery_settings_accept_typed_routes() -> None:
    settings = NotificationDeliverySettings.from_environment({
        "ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS_FILE": secret_file(
            '{"finance-pager":{"type":"pagerduty",'
            '"url":"https://events.pagerduty.test/v2/enqueue",'
            '"routing_key":"route-key"}}'
        ),
        "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra",
    })

    assert settings.endpoints["finance-pager"]["type"] == "pagerduty"

    with pytest.raises(ValueError, match="requires routing_key"):
        NotificationDeliverySettings.from_environment({
            "ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS_FILE": secret_file(
                '{"finance-pager":{"type":"pagerduty",'
                '"url":"https://events.pagerduty.test/v2/enqueue"}}'
            ),
            "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra",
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
        "ARTIO_ORCHESTRA_NOTIFICATION_WEBHOOKS_FILE": secret_file('{"ops":"https://hooks.example.test/artio-orchestra"}'),
        "ARTIO_ORCHESTRA_NOTIFICATION_BATCH_SIZE": "25",
        "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra",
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

        def fetchone(self):
            return None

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
        "ARTIO_ORCHESTRA_TENANT_ID": "xogta",
        "ARTIO_ORCHESTRA_REPOSITORY_ROOT": "/app",
        "ARTIO_ORCHESTRA_TRANSPORT": "postgres",
        "ARTIO_ORCHESTRA_BUS_DATABASE": "postgresql://bus.internal/artio-orchestra",
        "ARTIO_ORCHESTRA_POSTGRES_DSN": "postgresql://database/artio-orchestra",
    }
    settings = MasterSettings.from_environment(postgres_environment)

    assert settings.transport == "postgres"
    assert settings.bus_database == "postgresql://bus.internal/artio-orchestra"
    assert settings.kafka is None

    bus = _bus_for(settings)
    assert isinstance(bus, PostgresBus)
    bus.close()

    kafka_settings = MasterSettings.from_environment(environment())
    assert kafka_settings.transport == "kafka"
    assert kafka_settings.kafka is not None
    assert _bus_for(kafka_settings) == "kafka-bus"

    invalid = dict(postgres_environment)
    del invalid["ARTIO_ORCHESTRA_BUS_DATABASE"]
    with pytest.raises(ValueError, match="ARTIO_ORCHESTRA_BUS_DATABASE"):
        MasterSettings.from_environment(invalid)

    invalid = dict(postgres_environment)
    invalid["ARTIO_ORCHESTRA_TRANSPORT"] = "rabbitmq"
    with pytest.raises(ValueError, match="kafka or postgres"):
        MasterSettings.from_environment(invalid)


def test_outcome_consumer_runs_on_postgres_bus_end_to_end(tmp_path) -> None:
    import os

    from artio_orchestra_kafka.postgres_bus import PostgresBus

    dsn = os.environ.get("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN")
    if not dsn:
        pytest.skip("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN is not configured")

    connection = __import__("psycopg").connect(dsn, autocommit=True)
    with connection.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS artio_orchestra_bus_messages")
        cursor.execute("DROP TABLE IF EXISTS artio_orchestra_bus_offsets")
        cursor.execute("DROP TABLE IF EXISTS artio_orchestra_bus_leases")
    connection.close()

    settings = MasterSettings.from_environment({
        "ARTIO_ORCHESTRA_TENANT_ID": "xogta",
        "ARTIO_ORCHESTRA_REPOSITORY_ROOT": "/app",
        "ARTIO_ORCHESTRA_TRANSPORT": "postgres",
        "ARTIO_ORCHESTRA_BUS_DATABASE_FILE": secret_file(dsn),
        "ARTIO_ORCHESTRA_POSTGRES_DSN_FILE": secret_file(dsn),
    })
    bus = PostgresBus(dsn, idle_pause_seconds=0.0)
    published = []

    class Consumer:
        def process_once(self):
            record = bus.poll("artio-orchestra.xogta.outcomes", "artio-orchestra-master")
            if record is not None:
                published.append(record)
                bus.acknowledge(record, "artio-orchestra-master")
            else:
                application.stop()

    application = OutcomeConsumerApplication(settings, bus=bus, consumer=Consumer())
    bus.publish("artio-orchestra.xogta.outcomes", "run-1", b"payload")
    application.run()
    application.close()

    assert [record.value for record in published] == [b"payload"]
