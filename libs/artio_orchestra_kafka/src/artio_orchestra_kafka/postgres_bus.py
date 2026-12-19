"""PostgreSQL-backed transport for workspaces without Kafka.

Implements the same ``MessageBus`` contract as ``KafkaBus`` — at-least-once
delivery, per-topic ordering, and explicit manual acknowledgement — on top of
two tables. This is the fallback bus for mature workspaces whose operational
story is PostgreSQL rather than Kafka; the Master/Child boundary semantics
are otherwise unchanged.
"""

import json
import threading
import time
import uuid
from typing import Optional

from artio_orchestra_kafka.bus import BusRecord
from artio_orchestra_kafka.postgres_schema import AGENT_JOURNAL, ensure_relations

_SCHEMA = """
CREATE TABLE IF NOT EXISTS artio_orchestra_bus_messages (
    offset_id BIGSERIAL PRIMARY KEY,
    topic TEXT NOT NULL,
    key TEXT NOT NULL,
    payload BYTEA NOT NULL,
    published_at TIMESTAMPTZ NOT NULL DEFAULT now()
)
"""

_INDEX = """
CREATE INDEX IF NOT EXISTS idx_artio_orchestra_bus_messages_topic_offset
ON artio_orchestra_bus_messages (topic, offset_id)
"""

_OFFSETS = """
CREATE TABLE IF NOT EXISTS artio_orchestra_bus_offsets (
    topic TEXT NOT NULL,
    consumer_group TEXT NOT NULL,
    committed_offset BIGINT NOT NULL CHECK (committed_offset >= 0),
    PRIMARY KEY (topic, consumer_group)
)
"""

_LEASES = """
CREATE TABLE IF NOT EXISTS artio_orchestra_bus_leases (
    topic TEXT NOT NULL,
    consumer_group TEXT NOT NULL,
    offset_id BIGINT NOT NULL,
    owner TEXT NOT NULL,
    leased_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    lease_expires_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (topic, consumer_group, offset_id)
)
"""


_RELATIONS = (
    "artio_orchestra_bus_messages",
    "idx_artio_orchestra_bus_messages_topic_offset",
    "artio_orchestra_bus_offsets",
    "artio_orchestra_bus_leases",
)


class PostgresBus:
    """Durable database transport behind the Kafka-shaped bus protocol."""

    def __init__(
        self,
        dsn: str,
        connect=None,
        idle_pause_seconds: float = 0.2,
        sleeper: Optional[callable] = None,
        lease_seconds: int = 300,
        owner: Optional[str] = None,
        agent_journal: bool = False,
    ) -> None:
        if idle_pause_seconds < 0:
            raise ValueError("idle pause must not be negative")
        if lease_seconds < 1:
            raise ValueError("lease seconds must be positive")
        self._dsn = dsn
        self._lock = threading.Lock()
        self._idle_pause_seconds = idle_pause_seconds
        self._sleeper = sleeper or time.sleep
        self._lease_seconds = lease_seconds
        # One owner token per bus instance: concurrent replicas in the same
        # consumer group claim records exclusively instead of double-polling.
        self._owner = owner or "bus-{}".format(uuid.uuid4())
        # The Master, whose role owns the bus database, also creates the
        # Agents' journal tables there, so an Agent's role needs no DDL.
        self._agent_journal = agent_journal
        if connect is not None:
            # Test seam: a psycopg-compatible connection factory.
            self._connect = connect
            self._connection = None
            self._ensure_schema()
        else:
            import psycopg

            self._connect = psycopg.connect
            self._connection = self._open()
            self._ensure_schema()

    def _open(self):
        return self._connect(self._dsn, autocommit=True)

    def _connection_or_reconnect(self):
        if self._connection is None or self._connection.closed:
            self._connection = self._open()
        return self._connection

    def _ensure_schema(self) -> None:
        with self._lock:
            connection = self._connection_or_reconnect()
            with connection.cursor() as cursor:
                ensure_relations(cursor, _RELATIONS, (_SCHEMA, _INDEX, _OFFSETS, _LEASES))
                if self._agent_journal:
                    for relation, statement in AGENT_JOURNAL:
                        ensure_relations(cursor, (relation,), (statement,))

    def publish(self, topic: str, key: str, value: bytes) -> BusRecord:
        if not topic or not key or not isinstance(value, bytes):
            raise ValueError("topic, key, and byte payload are required")
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        INSERT INTO artio_orchestra_bus_messages (topic, key, payload)
                        VALUES (%s, %s, %s)
                        RETURNING offset_id
                        """,
                        (topic, key, value),
                    )
                    (offset_id,) = cursor.fetchone()
            except Exception:
                if not connection.closed:
                    connection.rollback()
                raise
        return BusRecord(topic=topic, key=key, value=value, offset=int(offset_id))

    def poll(self, topic: str, consumer_group: str) -> Optional[BusRecord]:
        """Claim the next record for this consumer group.

        Competing replicas never receive the same record while its lease is
        alive: the claim uses ``FOR UPDATE SKIP LOCKED`` so concurrent polls
        hand out distinct records, and a crashed replica's leases expire so
        its records redeliver (at-least-once) after ``lease_seconds``.
        """
        if not topic or not consumer_group:
            raise ValueError("topic and consumer_group are required")
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        WITH candidate AS (
                            SELECT m.offset_id, m.topic, m.key, m.payload
                            FROM artio_orchestra_bus_messages m
                            WHERE m.topic = %s
                              AND m.offset_id > COALESCE((
                                    SELECT committed_offset FROM artio_orchestra_bus_offsets
                                    WHERE topic = %s AND consumer_group = %s
                              ), 0)
                              AND NOT EXISTS (
                                    SELECT 1 FROM artio_orchestra_bus_leases l
                                    WHERE l.topic = m.topic
                                      AND l.consumer_group = %s
                                      AND l.offset_id = m.offset_id
                                      AND l.lease_expires_at > now()
                              )
                            ORDER BY m.offset_id
                            LIMIT 1
                            FOR UPDATE OF m SKIP LOCKED
                        ), claim AS (
                            INSERT INTO artio_orchestra_bus_leases (
                                topic, consumer_group, offset_id, owner,
                                lease_expires_at
                            )
                            SELECT c.topic, %s, c.offset_id, %s,
                                   now() + %s * interval '1 second'
                            FROM candidate c
                            ON CONFLICT (topic, consumer_group, offset_id) DO UPDATE SET
                                owner = EXCLUDED.owner,
                                leased_at = now(),
                                lease_expires_at = EXCLUDED.lease_expires_at
                            RETURNING offset_id
                        )
                        SELECT cl.offset_id, m.topic, m.key, m.payload
                        FROM claim cl
                        JOIN artio_orchestra_bus_messages m ON m.offset_id = cl.offset_id
                        """,
                        (
                            topic,
                            topic,
                            consumer_group,
                            consumer_group,
                            consumer_group,
                            self._owner,
                            self._lease_seconds,
                        ),
                    )
                    row = cursor.fetchone()
                    # Register the group at first delivery so lag is visible
                    # before its first acknowledgement.
                    cursor.execute(
                        """
                        INSERT INTO artio_orchestra_bus_offsets (topic, consumer_group, committed_offset)
                        VALUES (%s, %s, 0)
                        ON CONFLICT (topic, consumer_group) DO NOTHING
                        """,
                        (topic, consumer_group),
                    )
            except Exception:
                if not connection.closed:
                    connection.rollback()
                raise
        if row is None:
            # Mirror KafkaBus's blocking poll cadence: an empty database read
            # must not turn the consumer loop into a hot spin.
            if self._idle_pause_seconds > 0:
                self._sleeper(self._idle_pause_seconds)
            return None
        return BusRecord(
            topic=row[1],
            key=row[2],
            value=bytes(row[3]),
            offset=int(row[0]),
        )

    def acknowledge(self, record: BusRecord, consumer_group: str) -> None:
        """Commit the record's offset and release its processing lease.

        Offsets commit as a contiguous prefix: a completion cannot jump over
        a record another replica still holds a lease on. Such stragglers pin
        the committed offset until they are reclaimed (after lease expiry)
        and acknowledged, preserving at-least-once delivery.
        """
        if not record.topic or not consumer_group:
            raise ValueError("record topic and consumer_group are required")
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.cursor() as cursor:
                    # Mark this record done rather than merely releasing it:
                    # if a straggler below it pins the committed offset, a
                    # released record is unleased and above the commit, which
                    # is exactly what poll hands out next — the same record,
                    # again, forever. An acknowledged record keeps a lease
                    # owned by "acked" with no expiry; poll skips it, the
                    # commit ignores it as a blocker, and the commit that
                    # finally passes it deletes it with everything below.
                    cursor.execute(
                        """
                        INSERT INTO artio_orchestra_bus_leases (
                            topic, consumer_group, offset_id, owner, lease_expires_at
                        ) VALUES (%s, %s, %s, 'acked', 'infinity')
                        ON CONFLICT (topic, consumer_group, offset_id) DO UPDATE SET
                            owner = 'acked', leased_at = now(), lease_expires_at = 'infinity'
                        """,
                        (record.topic, consumer_group, record.offset),
                    )
                    cursor.execute(
                        """
                        SELECT COALESCE((
                            SELECT committed_offset FROM artio_orchestra_bus_offsets
                            WHERE topic = %s AND consumer_group = %s
                        ), 0)
                        """,
                        (record.topic, consumer_group),
                    )
                    (committed,) = cursor.fetchone()
                    if record.offset > committed:
                        cursor.execute(
                            """
                            SELECT count(*) FROM artio_orchestra_bus_leases
                            WHERE topic = %s AND consumer_group = %s
                              AND offset_id > %s AND offset_id < %s
                              AND owner <> 'acked'
                            """,
                            (record.topic, consumer_group, committed, record.offset),
                        )
                        (blocking,) = cursor.fetchone()
                        if not blocking:
                            cursor.execute(
                                """
                                INSERT INTO artio_orchestra_bus_offsets (topic, consumer_group, committed_offset)
                                VALUES (%s, %s, %s)
                                ON CONFLICT (topic, consumer_group) DO UPDATE SET
                                    committed_offset = EXCLUDED.committed_offset
                                WHERE EXCLUDED.committed_offset > artio_orchestra_bus_offsets.committed_offset
                                """,
                                (record.topic, consumer_group, record.offset),
                            )
                            # Roll forward over records acknowledged early:
                            # the furthest acked offset with no unacknowledged
                            # message between it and this one. Without this
                            # the commit waits for a later acknowledgement to
                            # pass them, and a quiet topic reports lag that
                            # nothing will ever deliver.
                            cursor.execute(
                                """
                                SELECT max(l.offset_id) FROM artio_orchestra_bus_leases l
                                WHERE l.topic = %s AND l.consumer_group = %s
                                  AND l.owner = 'acked' AND l.offset_id > %s
                                  AND NOT EXISTS (
                                    SELECT 1 FROM artio_orchestra_bus_messages m
                                    WHERE m.topic = l.topic
                                      AND m.offset_id > %s AND m.offset_id < l.offset_id
                                      AND NOT EXISTS (
                                        SELECT 1 FROM artio_orchestra_bus_leases a
                                        WHERE a.topic = m.topic AND a.consumer_group = l.consumer_group
                                          AND a.offset_id = m.offset_id AND a.owner = 'acked'))
                                """,
                                (record.topic, consumer_group, record.offset, record.offset),
                            )
                            (ahead,) = cursor.fetchone()
                            upto = max(record.offset, ahead or 0)
                            if upto > record.offset:
                                cursor.execute(
                                    """
                                    UPDATE artio_orchestra_bus_offsets SET committed_offset = %s
                                    WHERE topic = %s AND consumer_group = %s AND committed_offset < %s
                                    """,
                                    (upto, record.topic, consumer_group, upto),
                                )
                            cursor.execute(
                                """
                                DELETE FROM artio_orchestra_bus_leases
                                WHERE topic = %s AND consumer_group = %s
                                  AND offset_id <= %s
                                """,
                                (record.topic, consumer_group, upto),
                            )
            except Exception:
                if not connection.closed:
                    connection.rollback()
                raise

    def lag(self, topic: str, consumer_group: str) -> int:
        """Count records published past this group's committed offset."""
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        SELECT count(*) FROM artio_orchestra_bus_messages m
                        WHERE m.topic = %s
                          AND m.offset_id > COALESCE((
                                SELECT committed_offset FROM artio_orchestra_bus_offsets
                                WHERE topic = %s AND consumer_group = %s
                          ), 0)
                        """,
                        (topic, topic, consumer_group),
                    )
                    (count,) = cursor.fetchone()
            except Exception:
                if not connection.closed:
                    connection.rollback()
                raise
        return int(count)

    def purge_consumed_before(self, before) -> int:
        """Delete consumed messages older than the cutoff.

        A message is only removed when every group known for its topic has
        committed beyond it, so an idle consumer group pins its history.
        """
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(
                        """
                        DELETE FROM artio_orchestra_bus_messages m
                        USING artio_orchestra_bus_offsets o
                        WHERE o.topic = m.topic
                          AND o.committed_offset >= m.offset_id
                          AND m.published_at < %s
                          AND NOT EXISTS (
                              SELECT 1 FROM artio_orchestra_bus_offsets other
                              WHERE other.topic = m.topic
                                AND other.committed_offset < m.offset_id
                          )
                        """,
                        (before,),
                    )
                    deleted = cursor.rowcount
            except Exception:
                if not connection.closed:
                    connection.rollback()
                raise
        return deleted

    def close(self) -> None:
        with self._lock:
            if self._connection is not None and not self._connection.closed:
                self._connection.close()

    @staticmethod
    def describe(dsn: str) -> str:
        """Redacted transport descriptor safe for logs."""
        return json.dumps({"transport": "postgres", "dsn": dsn.split("@")[-1]})


def bus_lag_prometheus(dsn: str, connect=None) -> str:
    """Render every consumer group's lag as a Prometheus gauge.

    Read-only: covers all groups known to the bus database (Master outcome
    and heartbeat groups, plus each agent's work/control group), so operators
    without a Kafka exporter still see consumption health on /metrics.
    """
    connection = connect(dsn, autocommit=True) if connect else _default_connect(dsn)
    try:
        with connection.cursor() as cursor:
            cursor.execute(
                """
                SELECT o.topic, o.consumer_group,
                       (SELECT count(*) FROM artio_orchestra_bus_messages m
                        WHERE m.topic = o.topic
                          AND m.offset_id > o.committed_offset) AS lag
                FROM artio_orchestra_bus_offsets o
                ORDER BY o.topic, o.consumer_group
                """
            )
            rows = cursor.fetchall()
    finally:
        connection.close()
    lines = [
        "# HELP artio_orchestra_bus_lag Records published past the consumer group's committed offset.",
        "# TYPE artio_orchestra_bus_lag gauge",
    ]
    for topic, group, lag in rows:
        lines.append(
            'artio_orchestra_bus_lag{{topic="{}",consumer_group="{}"}} {}'.format(
                topic, group, int(lag)
            )
        )
    return "\n".join(lines) + ("\n" if len(lines) > 2 else "")


def _default_connect(dsn: str):
    import psycopg

    return psycopg.connect(dsn, autocommit=True)
