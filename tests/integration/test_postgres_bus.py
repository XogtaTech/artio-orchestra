import os
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from artio_orchestra_kafka.postgres_bus import PostgresBus

DSN = os.environ.get("ARTIO_ORCHESTRA_TEST_POSTGRES_DSN")
pytestmark = pytest.mark.skipif(not DSN, reason="ARTIO_ORCHESTRA_TEST_POSTGRES_DSN is not configured")

TOPIC = "artio-orchestra.xogta.finance.work.dispatch"
GROUP = "finance-agent-a"


@pytest.fixture()
def bus():
    connection = psycopg.connect(DSN, autocommit=True)
    with connection.cursor() as cursor:
        cursor.execute("DROP TABLE IF EXISTS artio_orchestra_bus_messages")
        cursor.execute("DROP TABLE IF EXISTS artio_orchestra_bus_offsets")
        cursor.execute("DROP TABLE IF EXISTS artio_orchestra_bus_leases")
    connection.close()

    instance = PostgresBus(DSN)
    yield instance
    instance.close()


def _publish(bus, key, payload):
    return bus.publish(TOPIC, key, payload)


def test_postgres_bus_delivers_in_order_with_manual_acknowledgement(bus) -> None:
    first = _publish(bus, "job-1", b"one")
    second = _publish(bus, "job-2", b"two")
    assert first.offset < second.offset

    polled = bus.poll(TOPIC, GROUP)
    assert polled is not None and polled.value == b"one"
    # A record under an active lease is never handed out twice: the next
    # poll claims the following record instead (competing-consumer rule).
    following = bus.poll(TOPIC, GROUP)
    assert following is not None and following.value == b"two"

    # Committing out of order is blocked by the still-outstanding first
    # record: the offset prefix cannot skip it.
    bus.acknowledge(following, GROUP)
    assert bus.lag(TOPIC, GROUP) == 2

    bus.acknowledge(polled, GROUP)
    assert bus.lag(TOPIC, GROUP) == 1
    # The refused acknowledgement redelivers: at-least-once, never a skip.
    redelivered = bus.poll(TOPIC, GROUP)
    assert redelivered is not None and redelivered.value == b"two"
    bus.acknowledge(redelivered, GROUP)
    assert bus.poll(TOPIC, GROUP) is None
    assert bus.lag(TOPIC, GROUP) == 0


def test_postgres_bus_offsets_are_per_consumer_group(bus) -> None:
    _publish(bus, "job-1", b"payload")
    other_group = "finance-agent-b"

    for group in (GROUP, other_group):
        record = bus.poll(TOPIC, group)
        assert record is not None and record.value == b"payload"
        bus.acknowledge(record, group)

    assert bus.poll(TOPIC, GROUP) is None
    assert bus.poll(TOPIC, other_group) is None


def test_postgres_bus_purge_only_removes_fully_consumed_messages(bus) -> None:
    stale = _publish(bus, "job-1", b"stale")
    _publish(bus, "job-2", b"fresh")
    cutoff = datetime.now(timezone.utc) + timedelta(seconds=5)

    # No consumer group has committed yet: nothing may be deleted.
    assert bus.purge_consumed_before(cutoff) == 0

    record = bus.poll(TOPIC, GROUP)
    assert record.offset == stale.offset
    bus.acknowledge(record, GROUP)

    # Only the consumed message is removable; 'fresh' stays pending.
    deleted = bus.purge_consumed_before(cutoff)
    assert deleted == 1
    following = bus.poll(TOPIC, GROUP)
    assert following is not None and following.value == b"fresh"
    bus.acknowledge(following, GROUP)
    assert bus.poll(TOPIC, GROUP) is None


def test_postgres_bus_hands_distinct_records_to_competing_replicas(bus) -> None:
    from concurrent.futures import ThreadPoolExecutor

    for index in range(40):
        _publish(bus, "job-{}".format(index), "payload-{}".format(index).encode())

    processed = []
    lock = __import__("threading").Lock()

    def consume(_):
        while True:
            record = bus.poll(TOPIC, GROUP)
            if record is None:
                return None
            with lock:
                processed.append(record.value)
                bus.acknowledge(record, GROUP)

    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(consume, range(4)))

    assert sorted(processed) == sorted(
        "payload-{}".format(index).encode() for index in range(40)
    )
    # Every record delivered exactly once across all replicas.
    assert len(processed) == len(set(processed))
    assert bus.poll(TOPIC, GROUP) is None


def test_postgres_bus_redelivers_after_lease_expiry(bus) -> None:
    record = _publish(bus, "job-1", b"redeliver")
    claimed = bus.poll(TOPIC, GROUP)
    assert claimed.offset == record.offset

    # A second replica polls while the lease is alive: nothing to claim.
    other = PostgresBus(DSN, idle_pause_seconds=0.0, owner="replica-b")
    try:
        assert other.poll(TOPIC, GROUP) is None
    finally:
        other.close()

    # Simulate the first replica crashing: force the lease to expire.
    import psycopg

    connection = psycopg.connect(DSN, autocommit=True)
    with connection.cursor() as cursor:
        cursor.execute("UPDATE artio_orchestra_bus_leases SET lease_expires_at = now()")
    connection.close()

    recovered = other.poll(TOPIC, GROUP)
    try:
        assert recovered is not None and recovered.value == b"redeliver"
        other.acknowledge(recovered, GROUP)
        assert other.poll(TOPIC, GROUP) is None
    finally:
        other.close()


def test_postgres_execution_store_shares_journal_across_replicas() -> None:
    from datetime import datetime, timezone
    from uuid import uuid4

    from artio_orchestra_core import RuntimeType
    from artio_orchestra_agent.postgres_execution_store import PostgresExecutionStore

    store_a = PostgresExecutionStore(DSN)
    store_b = PostgresExecutionStore(DSN)
    message_id = str(uuid4())
    started = datetime(2026, 8, 24, 13, 0, tzinfo=timezone.utc)

    try:
        created = store_a.start(message_id, "run-1", RuntimeType.LAMBDA, started)

        # Replica B observes the same run identity immediately.
        observed = store_b.get(message_id)
        assert observed.run_id == created.run_id

        handle = '{"function_name":"ledger","request_id":"request-9"}'
        store_b.attach_remote_handle(message_id, RuntimeType.LAMBDA, handle)
        assert store_a.get(message_id).remote_handle == handle

        completed = store_b.complete(message_id, started.replace(minute=5))
        assert completed.status == "COMPLETED"
        assert store_a.find(message_id).completed_at is not None
    finally:
        store_a.close()
        store_b.close()


def test_bus_lag_prometheus_reports_per_group_backlog(bus) -> None:
    from artio_orchestra_kafka.postgres_bus import bus_lag_prometheus

    _publish(bus, "job-1", b"one")
    _publish(bus, "job-2", b"two")

    # Before any delivery no group is known to the bus database.
    assert "artio_orchestra_bus_lag{" not in bus_lag_prometheus(DSN)

    record = bus.poll(TOPIC, GROUP)
    rendered = bus_lag_prometheus(DSN)
    assert "# TYPE artio_orchestra_bus_lag gauge" in rendered
    assert 'artio_orchestra_bus_lag{topic="%s",consumer_group="%s"} 2' % (TOPIC, GROUP) in rendered

    bus.acknowledge(record, GROUP)
    second = bus.poll(TOPIC, GROUP)
    bus.acknowledge(second, GROUP)

    rendered = bus_lag_prometheus(DSN)
    assert 'artio_orchestra_bus_lag{topic="%s",consumer_group="%s"} 0' % (TOPIC, GROUP) in rendered
