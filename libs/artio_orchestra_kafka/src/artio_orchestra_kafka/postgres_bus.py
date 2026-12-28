"""PostgreSQL-backed transport for workspaces without Kafka.

Implements the same ``MessageBus`` contract as ``KafkaBus`` — at-least-once
delivery, per-topic ordering, and explicit manual acknowledgement — on top of
two tables. This is the fallback bus for mature workspaces whose operational
story is PostgreSQL rather than Kafka; the Master/Child boundary semantics
are otherwise unchanged.
"""

import json
import logging
import threading
import time
import uuid
from typing import Optional

from psycopg.errors import InsufficientPrivilege

from artio_orchestra_kafka.bus import BusRecord
from artio_orchestra_kafka.outage import connect as network_connect
from artio_orchestra_kafka.postgres_schema import (
    AGENT_JOURNAL,
    ensure_journal_outcomes,
    ensure_relations,
    run_ddl,
)

LOGGER = logging.getLogger(__name__)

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

# Offsets of a topic become visible in order. BIGSERIAL alone does not give
# that: a number is taken before its transaction commits, so a consumer could
# read and commit offset 11 while 10 was still uncommitted, and never see 10.
# The trigger holds a lock per topic from taking the number until the commit,
# and takes the number under it. Being in the database, it covers every
# writer, an earlier version's process included. Its comment is the time it
# was installed, which the retention purge reads.
_ORDERED_TRIGGER = "artio_orchestra_bus_publish_in_order"
_ORDERED = """
CREATE OR REPLACE FUNCTION artio_orchestra_bus_publish_in_order() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock(hashtextextended('artio-orchestra-bus-topic:' || NEW.topic, 0));
    NEW.offset_id := nextval(format('%I.%I', TG_TABLE_SCHEMA, 'artio_orchestra_bus_messages_offset_id_seq'));
    RETURN NEW;
END
$$;
CREATE OR REPLACE TRIGGER artio_orchestra_bus_publish_in_order
BEFORE INSERT ON artio_orchestra_bus_messages
FOR EACH ROW EXECUTE FUNCTION artio_orchestra_bus_publish_in_order();
DO $$ BEGIN
    EXECUTE format(
        'COMMENT ON TRIGGER artio_orchestra_bus_publish_in_order ON artio_orchestra_bus_messages IS %L',
        to_char(clock_timestamp() AT TIME ZONE 'utc', 'YYYY-MM-DD"T"HH24:MI:SS"Z"'));
END $$
"""

# When the trigger was installed; no row if it was not.
_ORDERED_SINCE = """
SELECT obj_description(oid, 'pg_trigger')::timestamptz FROM pg_trigger
WHERE tgrelid = to_regclass('artio_orchestra_bus_messages') AND tgname = %s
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
        # What was polled and found empty since anything last happened here.
        self._quiet = set()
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
            self._connect = network_connect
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
                self._ensure_order(cursor)
                if self._agent_journal:
                    for relation, statement in AGENT_JOURNAL:
                        ensure_relations(cursor, (relation,), (statement,))
                    ensure_journal_outcomes(cursor)

    @staticmethod
    def _ensure_order(cursor) -> None:
        cursor.execute(_ORDERED_SINCE, (_ORDERED_TRIGGER,))
        if cursor.fetchone() is not None:
            return
        try:
            run_ddl(cursor, (_ORDERED,))
        except InsufficientPrivilege:
            LOGGER.warning(
                "trigger %s is missing and this role may not create it: until a Master of this "
                "version has started, a message can be passed over when two processes publish to "
                "one topic at the same moment", _ORDERED_TRIGGER,
            )

    @staticmethod
    def _lock_group(cursor, topic: str, consumer_group: str) -> None:
        """One replica of a group at a time claims or commits, to the end of the
        transaction. The next statement sees all that the previous holder did."""
        cursor.execute(
            "SELECT pg_advisory_xact_lock(hashtextextended("
            "'artio-orchestra-bus-group:' || %s || '/' || %s, 0))",
            (topic, consumer_group),
        )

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
        self._quiet.clear()
        return BusRecord(topic=topic, key=key, value=value, offset=int(offset_id))

    def poll(self, topic: str, consumer_group: str) -> Optional[BusRecord]:
        """Claim the next record for this consumer group.

        Competing replicas never receive the same record while its lease is
        alive: they claim one at a time, under the group's lock, so each sees
        the leases of the others. A crashed replica's leases expire, so its
        records redeliver (at-least-once) after ``lease_seconds``.
        """
        if not topic or not consumer_group:
            raise ValueError("topic and consumer_group are required")
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.transaction(), connection.cursor() as cursor:
                    self._lock_group(cursor, topic, consumer_group)
                    cursor.execute(
                        """
                        WITH candidate AS (
                            SELECT m.offset_id, m.topic, m.key, m.payload
                            FROM artio_orchestra_bus_messages m
                            WHERE m.topic >= %s AND m.topic <= %s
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
                            -- As in the purge: read the (topic, offset_id) index.
                            ORDER BY m.topic, m.offset_id
                            LIMIT 1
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
                            -- An earlier version claims without the lock.
                            WHERE artio_orchestra_bus_leases.lease_expires_at <= now()
                            RETURNING offset_id
                        ), known AS (
                            -- Register the group at its first poll, so lag is
                            -- visible before its first acknowledgement.
                            INSERT INTO artio_orchestra_bus_offsets (topic, consumer_group, committed_offset)
                            VALUES (%s, %s, 0)
                            ON CONFLICT (topic, consumer_group) DO NOTHING
                        )
                        SELECT cl.offset_id, m.topic, m.key, m.payload
                        FROM claim cl
                        JOIN artio_orchestra_bus_messages m ON m.offset_id = cl.offset_id
                        """,
                        (
                            topic,
                            topic,
                            topic,
                            consumer_group,
                            consumer_group,
                            consumer_group,
                            self._owner,
                            self._lease_seconds,
                            topic,
                            consumer_group,
                        ),
                    )
                    row = cursor.fetchone()
            except Exception:
                if not connection.closed:
                    connection.rollback()
                raise
        if row is None:
            self._pause_if_idle((topic, consumer_group))
            return None
        self._quiet.clear()
        return BusRecord(
            topic=row[1],
            key=row[2],
            value=bytes(row[3]),
            offset=int(row[0]),
        )

    def _pause_if_idle(self, polled) -> None:
        """Keep an idle loop from spinning, without holding up a busy one.

        A loop may poll several topics in turn. One of them being empty says
        nothing: the pause is for a whole round that found nothing, which is
        when a topic already found empty comes up again with no record read,
        published or acknowledged in between. It is as long as one pause for
        each topic, so an idle process asks as seldom as if each poll paused.
        """
        if polled in self._quiet:
            if self._idle_pause_seconds > 0:
                self._sleeper(self._idle_pause_seconds * len(self._quiet))
            self._quiet.clear()
        self._quiet.add(polled)

    def has_group(self, topic: str, consumer_group: str) -> bool:
        """Whether a consumer group has ever polled the topic."""
        with self._lock:
            with self._connection_or_reconnect().cursor() as cursor:
                cursor.execute(
                    "SELECT 1 FROM artio_orchestra_bus_offsets WHERE topic = %s AND consumer_group = %s",
                    (topic, consumer_group),
                )
                return cursor.fetchone() is not None

    def acknowledge(self, record: BusRecord, consumer_group: str) -> None:
        """Commit the record's offset and release its processing lease.

        The committed offset never passes a message the group has not
        acknowledged: one another replica holds, one whose lease expired, or
        one nobody has claimed yet. Such a message holds the commit back until
        it is delivered and acknowledged (at-least-once).
        """
        if not record.topic or not consumer_group:
            raise ValueError("record topic and consumer_group are required")
        self._quiet.clear()
        group = (record.topic, consumer_group)
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.transaction(), connection.cursor() as cursor:
                    self._lock_group(cursor, *group)
                    # Mark this record done rather than merely releasing it:
                    # if a straggler below it pins the committed offset, a
                    # released record is unleased and above the commit, which
                    # is exactly what poll hands out next — the same record,
                    # again, forever. An acknowledged record keeps a lease
                    # owned by "acked" with no expiry; poll skips it, and the
                    # commit that finally passes it deletes it with everything
                    # below.
                    cursor.execute(
                        """
                        WITH known AS (
                            INSERT INTO artio_orchestra_bus_offsets (topic, consumer_group, committed_offset)
                            VALUES (%s, %s, 0)
                            ON CONFLICT (topic, consumer_group) DO NOTHING
                        )
                        INSERT INTO artio_orchestra_bus_leases (
                            topic, consumer_group, offset_id, owner, lease_expires_at
                        )
                        SELECT %s, %s, %s, 'acked', 'infinity'
                        WHERE %s > COALESCE((
                            SELECT committed_offset FROM artio_orchestra_bus_offsets
                            WHERE topic = %s AND consumer_group = %s
                        ), 0)
                        ON CONFLICT (topic, consumer_group, offset_id) DO UPDATE SET
                            owner = 'acked', leased_at = now(), lease_expires_at = 'infinity'
                        """,
                        (*group, *group, record.offset, record.offset, *group),
                    )
                    if cursor.rowcount == 0:
                        return  # committed already
                    # Commit up to the last acknowledged record before the
                    # first message that is not.
                    cursor.execute(
                        """
                        WITH waiting AS (
                            SELECT m.offset_id FROM artio_orchestra_bus_messages m
                            WHERE m.topic >= %s AND m.topic <= %s AND m.offset_id > (
                                SELECT committed_offset FROM artio_orchestra_bus_offsets
                                WHERE topic = %s AND consumer_group = %s
                            ) AND NOT EXISTS (
                                SELECT 1 FROM artio_orchestra_bus_leases l
                                WHERE l.topic = m.topic AND l.consumer_group = %s
                                  AND l.offset_id = m.offset_id AND l.owner = 'acked'
                            )
                            ORDER BY m.topic, m.offset_id LIMIT 1
                        ), done AS (
                            DELETE FROM artio_orchestra_bus_leases
                            WHERE topic = %s AND consumer_group = %s
                              AND offset_id < COALESCE((SELECT offset_id FROM waiting), 9223372036854775807)
                            RETURNING offset_id, owner
                        )
                        UPDATE artio_orchestra_bus_offsets o SET committed_offset = upto.committed
                        FROM (SELECT max(offset_id) AS committed FROM done WHERE owner = 'acked') AS upto
                        WHERE o.topic = %s AND o.consumer_group = %s AND upto.committed > o.committed_offset
                        """,
                        (record.topic, record.topic, *group, consumer_group, *group, *group),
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

    def purge_consumed_before(self, before, limit: int = 1000) -> int:
        """Delete at most ``limit`` messages older than the cutoff that every
        consumer group known for their topic has committed.

        A record that is pending, claimed or awaiting redelivery is above its
        group's committed offset, so it stays however old it is; an idle group
        pins its topic. A topic no group reads, such as the dead letters,
        keeps everything. A topic's messages go in offset order, so one stays
        while an earlier one is still inside the retention period.

        Nothing goes until one retention period after messages began to be
        published in order. Before that a message could be passed over and
        never delivered; the wait leaves those where an operator can find them
        (docs/retention.md).
        """
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        deleted = 0
        with self._lock:
            connection = self._connection_or_reconnect()
            try:
                with connection.cursor() as cursor:
                    cursor.execute(_ORDERED_SINCE, (_ORDERED_TRIGGER,))
                    since = cursor.fetchone()
                    if since is None or since[0] is None or before < since[0]:
                        return 0
                    # One index probe per topic for its oldest consumed message.
                    # The topic is given as a range, and sorted by, so that
                    # PostgreSQL reads the (topic, offset_id) index: for an
                    # equality it may walk the primary key instead, through
                    # every other topic's messages.
                    cursor.execute(
                        """
                        SELECT consumed.topic
                        FROM (
                            SELECT topic, min(committed_offset) AS upto
                            FROM artio_orchestra_bus_offsets GROUP BY topic
                        ) AS consumed
                        CROSS JOIN LATERAL (
                            SELECT m.published_at FROM artio_orchestra_bus_messages m
                            WHERE m.topic >= consumed.topic AND m.topic <= consumed.topic
                              AND m.offset_id <= consumed.upto
                            ORDER BY m.topic, m.offset_id LIMIT 1
                        ) AS oldest
                        WHERE oldest.published_at < %s
                        ORDER BY oldest.published_at
                        """,
                        (before,),
                    )
                    for (topic,) in cursor.fetchall():
                        if deleted >= limit:
                            break
                        cursor.execute(
                            """
                            DELETE FROM artio_orchestra_bus_messages
                            WHERE offset_id = ANY (ARRAY(
                                SELECT head.offset_id FROM (
                                    SELECT m.offset_id, m.published_at
                                    FROM artio_orchestra_bus_messages m
                                    WHERE m.topic >= %s AND m.topic <= %s AND m.offset_id <= (
                                        SELECT min(committed_offset)
                                        FROM artio_orchestra_bus_offsets WHERE topic = %s
                                    )
                                    ORDER BY m.topic, m.offset_id
                                    LIMIT %s
                                    FOR UPDATE SKIP LOCKED
                                ) AS head
                                WHERE head.published_at < %s
                            ))
                            """,
                            (topic, topic, topic, limit - deleted, before),
                        )
                        deleted += cursor.rowcount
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
