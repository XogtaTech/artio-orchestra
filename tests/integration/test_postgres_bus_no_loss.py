"""No message is ever passed over: a group's committed offset stays below
every message the group has not acknowledged, against real PostgreSQL."""

import re
import threading
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import datetime, timezone
from pathlib import Path

import psycopg
import pytest

from artio_orchestra_core import ContractCodec, OutcomeStatus
from artio_orchestra_kafka import DeadLetterPublisher, TopicNames
from artio_orchestra_kafka.bus import BusRecord
from artio_orchestra_kafka.postgres_bus import PostgresBus
from artio_orchestra_master.state_store import PostgresSchedulerStateStore
from tests.integration.test_local_orchestration import work_request
from tests.unit.test_scheduler_state_store import outcome

ROOT = Path(__file__).resolve().parents[2]

TOPIC, GROUP = "artio-orchestra.xogta.finance.work.dispatch", "agent-a"


def _bus(dsn, **options):
    return PostgresBus(dsn, idle_pause_seconds=0.0, **options)


def _claiming(dsn, group):
    """An earlier version's replica in the middle of claiming the first message:
    its row is locked, and its lease is not visible to anyone yet."""
    connection = psycopg.connect(dsn)
    offset, value = connection.execute(
        "SELECT offset_id, payload FROM artio_orchestra_bus_messages ORDER BY offset_id LIMIT 1 "
        "FOR UPDATE SKIP LOCKED").fetchone()
    connection.execute(
        "INSERT INTO artio_orchestra_bus_leases VALUES (%s, %s, %s, 'replica', now(), now() + interval '5 minutes')",
        (TOPIC, group, offset))
    return connection, BusRecord(topic=TOPIC, key="p", value=bytes(value), offset=offset)


def _drain(bus, group=GROUP):
    values = []
    while (record := bus.poll(TOPIC, group)) is not None:
        values.append(record.value)
        bus.acknowledge(record, group)
    return values


def test_a_message_committed_after_a_later_one_was_consumed_is_delivered(postgres_dsn) -> None:
    bus = _bus(postgres_dsn)
    with psycopg.connect(postgres_dsn) as slow, ThreadPoolExecutor(1) as pool:
        # An earlier version's publisher: it has its offset, and has not committed.
        slow.execute(
            "INSERT INTO artio_orchestra_bus_messages (topic, key, payload) VALUES (%s, 'p', 'first')", (TOPIC,))
        later = pool.submit(_bus(postgres_dsn).publish, TOPIC, "p", b"second")
        threading.Event().wait(0.5)  # time enough to publish, if nothing holds it back
        delivered = _drain(bus)
        slow.commit()
        later.result(timeout=10)
        delivered += _drain(bus)
    assert sorted(delivered) == [b"first", b"second"]
    assert bus.lag(TOPIC, GROUP) == 0


@pytest.mark.parametrize("dies", (True, False))
def test_a_message_another_replica_is_just_claiming_is_not_passed_over(postgres_dsn, dies) -> None:
    bus = _bus(postgres_dsn)
    assert bus.poll(TOPIC, GROUP) is None  # the group is known
    for value in (b"first", b"second"):
        bus.publish(TOPIC, "p", value)
    replica, claimed = _claiming(postgres_dsn, GROUP)
    with ThreadPoolExecutor(1) as pool:
        meanwhile = pool.submit(_drain, bus)
        threading.Event().wait(0.5)
        replica.rollback() if dies else replica.commit()
        delivered = meanwhile.result(timeout=10) + _drain(bus)
    replica.close()
    if dies:
        assert sorted(delivered) == [b"first", b"second"]
    else:
        assert delivered == [b"second"]
        assert bus.lag(TOPIC, GROUP) == 2  # held back by the claim
        bus.acknowledge(claimed, GROUP)
    assert bus.lag(TOPIC, GROUP) == 0


def test_a_message_another_group_is_just_claiming_is_not_passed_over(postgres_dsn) -> None:
    """Every Agent of a project is a group of its own on the same topic."""
    bus = _bus(postgres_dsn)
    for group in ("agent-a", "agent-b"):
        assert bus.poll(TOPIC, group) is None
    for value in (b"first", b"second"):
        bus.publish(TOPIC, "p", value)
    other, _ = _claiming(postgres_dsn, "agent-b")
    delivered = _drain(bus, "agent-a")
    other.commit()
    other.close()
    assert sorted(delivered + _drain(bus, "agent-a")) == [b"first", b"second"]


def test_acknowledgements_out_of_order_commit_up_to_the_first_one_missing(postgres_dsn) -> None:
    bus = _bus(postgres_dsn)
    for index in range(4):
        bus.publish(TOPIC, "p", b"%d" % index)
    records = [bus.poll(TOPIC, GROUP) for _ in range(4)]
    for index, lag in ((2, 4), (0, 3), (3, 3), (1, 0), (1, 0)):
        bus.acknowledge(records[index], GROUP)
        assert bus.lag(TOPIC, GROUP) == lag
    with psycopg.connect(postgres_dsn) as connection:
        assert connection.execute("SELECT count(*) FROM artio_orchestra_bus_leases").fetchone()[0] == 0


def test_an_existing_database_gains_the_publish_order_once(postgres_dsn) -> None:
    _bus(postgres_dsn).close()
    with psycopg.connect(postgres_dsn, autocommit=True) as connection:  # as v1.6.6 left it
        connection.execute("DROP TRIGGER artio_orchestra_bus_publish_in_order ON artio_orchestra_bus_messages")
        connection.execute("DROP FUNCTION artio_orchestra_bus_publish_in_order")
        with ThreadPoolExecutor(6) as pool:
            buses = list(pool.map(_bus, [postgres_dsn] * 6))
        assert connection.execute(
            "SELECT count(*) FROM pg_trigger WHERE tgrelid = 'artio_orchestra_bus_messages'::regclass "
            "AND NOT tgisinternal").fetchone()[0] == 1
    offsets = [bus.publish(TOPIC, "p", b"").offset for bus in buses]
    assert offsets == sorted(offsets) and len(set(offsets)) == 6


def test_what_many_publishers_send_every_group_receives(postgres_dsn) -> None:
    publishers, each, replicas, groups = 12, 40, 3, ("agent-a", "agent-b")
    _bus(postgres_dsn).close()
    published, finished, received = Counter(), threading.Event(), {group: Counter() for group in groups}
    lock = threading.Lock()

    def publish(number):
        bus = _bus(postgres_dsn)
        for index in range(each):
            value = "{}-{}".format(number, index).encode()
            bus.publish(TOPIC, "p", value)
            with lock:
                published[value] += 1

    def consume(group):
        bus = _bus(postgres_dsn)
        while True:
            over = finished.is_set()
            record = bus.poll(TOPIC, group)
            if record is None:
                if over:
                    return
                continue
            bus.acknowledge(record, group)
            with lock:
                received[group][record.value] += 1

    with ThreadPoolExecutor(publishers + replicas * len(groups)) as pool:
        consumers = [pool.submit(consume, group) for group in groups for _ in range(replicas)]
        for publisher in [pool.submit(publish, number) for number in range(publishers)]:
            publisher.result()
        finished.set()
        for consumer in consumers:
            consumer.result()
    # A record a replica had just claimed when the others stopped.
    for group in groups:
        for value in _drain(_bus(postgres_dsn), group):
            received[group][value] += 1
    assert len(published) == publishers * each
    for group in groups:
        assert received[group] == published, "{} lost {}".format(group, published - received[group])
        assert _bus(postgres_dsn).lag(TOPIC, group) == 0


def _documented(name, **values):
    text = (ROOT / "docs/retention.md").read_text(encoding="utf-8")
    query = re.search(r"```sql\n-- {}\n(.*?)```".format(re.escape(name)), text, re.DOTALL).group(1)
    for placeholder, value in values.items():
        query = query.replace("<{}>".format(placeholder), str(value))
    return query


def test_the_documented_queries_find_what_an_earlier_version_passed_over(postgres_dsn) -> None:
    codec, bus = ContractCodec(ROOT), _bus(postgres_dsn)
    group, outcomes = "artio-orchestra-agent-finance-agent-a", TopicNames.outcomes("xogta")

    def dispatch(target="finance-agent-a"):
        work = work_request()
        work = replace(work, envelope=replace(work.envelope, target=target))
        return work.envelope.message_id, bus.publish(TOPIC, "finance", codec.encode(work))

    lost, lost_record = dispatch()
    ran, _ = dispatch()
    _, poison = dispatch()
    dispatch(target="finance-agent-b")  # this group acknowledged it as not its own
    for status in (OutcomeStatus.RUNNING, OutcomeStatus.SUCCESS):
        bus.publish(outcomes, "finance", codec.encode(
            outcome(status, datetime.now(timezone.utc), correlation_id=ran)))
    DeadLetterPublisher("xogta", bus, codec).quarantine(poison, group, RuntimeError("no"))
    dispatch()  # not committed yet
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute(  # as v1.6.6 could leave it
            "UPDATE artio_orchestra_bus_offsets SET committed_offset = "
            "(SELECT max(offset_id) - 1 FROM artio_orchestra_bus_messages)")
        rows = connection.execute(_documented("passed-over dispatches")).fetchall()
        assert [(row[0], row[2], row[4]) for row in rows] == [(lost_record.offset, group, lost)]
        assert len(connection.execute(_documented("outcomes of one dispatch", message_id=ran)).fetchall()) == 2
        assert connection.execute(_documented("outcomes of one dispatch", message_id=lost)).fetchall() == []
    store = PostgresSchedulerStateStore(postgres_dsn)
    store.record_dispatch("finance", "daily-ledger", lost, datetime.now(timezone.utc))
    with psycopg.connect(postgres_dsn) as connection:
        waiting = connection.execute(_documented("dispatches without a final outcome")).fetchall()
    assert [row[0] for row in waiting] == [lost]
