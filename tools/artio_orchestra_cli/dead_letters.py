import hashlib
import os
from typing import Dict, List, Mapping, Optional

from artio_orchestra_core import ContractCodec, secretenv
from artio_orchestra_kafka import KafkaBus, KafkaClientConfig, MessageBus, TopicNames
from artio_orchestra_kafka.bus import BusRecord
from artio_orchestra_kafka.postgres_bus import PostgresBus


def process_dead_letters(
    bus: MessageBus,
    codec: ContractCodec,
    tenant_id: str,
    consumer_group: str,
    limit: int,
    replay: bool = False,
    dead_letter_id: Optional[str] = None,
) -> List[Dict[str, object]]:
    if limit < 1:
        raise ValueError("limit must be at least 1")
    if dead_letter_id is not None and not isinstance(bus, PostgresDeadLetters):
        raise ValueError("--dead-letter-id is for the PostgreSQL transport; Kafka reads its topic in order")
    records = []
    topic = TopicNames.dead_letters(tenant_id)
    while len(records) < limit:
        record = bus.poll(topic, consumer_group)
        if record is None:
            break
        dead_letter = codec.decode_dead_letter(record.value)
        if dead_letter_id is not None and dead_letter.dead_letter_id != dead_letter_id:
            continue
        if dead_letter.tenant_id != tenant_id:
            raise ValueError("dead-letter tenant does not match requested tenant")
        if not dead_letter.source_topic.startswith("artio-orchestra.{}.".format(tenant_id)):
            raise ValueError("dead-letter source topic is outside the tenant namespace")
        if dead_letter.source_topic == topic:
            raise ValueError("dead-letter records cannot be replayed to the dead-letter topic")
        if replay:
            bus.publish(
                dead_letter.source_topic,
                dead_letter.source_key,
                dead_letter.payload,
            )
        bus.acknowledge(record, consumer_group)
        records.append({
            "dead_letter_id": dead_letter.dead_letter_id,
            "tenant_id": dead_letter.tenant_id,
            "source_topic": dead_letter.source_topic,
            "source_key": dead_letter.source_key,
            "source_partition": dead_letter.source_partition,
            "source_offset": dead_letter.source_offset,
            "consumer_group": dead_letter.consumer_group,
            "failed_at": dead_letter.failed_at.isoformat(),
            "error_type": dead_letter.error_type,
            "error_message": dead_letter.error_message,
            "payload_size": len(dead_letter.payload),
            "payload_sha256": hashlib.sha256(dead_letter.payload).hexdigest(),
            "replayed": replay,
        })
    if dead_letter_id is not None and not records:
        raise ValueError("no dead letter {} for tenant {}".format(dead_letter_id, tenant_id))
    return records


class PostgresDeadLetters:
    """The dead letters of a bus database, read without claiming them.

    A consumer group that reads the topic lets the retention purge remove what
    it has acknowledged, so ``inspect`` and a replay by id join none: a dead
    letter is the only copy of its message. It starts after what the replay
    group has replayed, or from the first when asked for one by id.
    """

    def __init__(self, dsn: str, after_group: Optional[str] = None) -> None:
        import psycopg

        self._bus = PostgresBus(dsn)
        self._connection = psycopg.connect(dsn, autocommit=True)
        self._after_group = after_group
        self._last: Optional[int] = None

    def poll(self, topic: str, consumer_group: str) -> Optional[BusRecord]:
        if self._last is None:
            row = self._connection.execute(
                "SELECT committed_offset FROM artio_orchestra_bus_offsets WHERE topic = %s AND consumer_group = %s",
                (topic, self._after_group or ""),
            ).fetchone()
            self._last = row[0] if row else 0
        row = self._connection.execute(
            """
            SELECT offset_id, key, payload FROM artio_orchestra_bus_messages
            WHERE topic = %s AND offset_id > %s ORDER BY offset_id LIMIT 1
            """,
            (topic, self._last),
        ).fetchone()
        if row is None:
            return None
        self._last = row[0]
        return BusRecord(topic=topic, key=row[1], value=bytes(row[2]), offset=row[0])

    def acknowledge(self, record: BusRecord, consumer_group: str) -> None:
        """Nothing was claimed."""

    def publish(self, topic: str, key: str, value: bytes) -> BusRecord:
        return self._bus.publish(topic, key, value)


def bus_from_environment(
    replay: bool, dead_letter_id: Optional[str] = None, environment: Mapping[str, str] = os.environ,
):
    """The bus of the transport the Master runs on (ARTIO_ORCHESTRA_TRANSPORT)."""
    transport = environment.get("ARTIO_ORCHESTRA_TRANSPORT", "kafka").strip().lower() or "kafka"
    if transport == "kafka":
        return kafka_bus_from_environment(environment)
    if transport != "postgres":
        raise ValueError("ARTIO_ORCHESTRA_TRANSPORT must be kafka or postgres")
    dsn = secretenv.require("ARTIO_ORCHESTRA_BUS_DATABASE", environment, dsn=True)
    if dead_letter_id is not None:
        return PostgresDeadLetters(dsn)
    return PostgresBus(dsn, idle_pause_seconds=0) if replay else PostgresDeadLetters(dsn, after_group=REPLAY_GROUP)


#: The consumer group ``replay`` reads the dead letters in.
REPLAY_GROUP = "artio-orchestra-dead-letter-operator-replay"


def kafka_bus_from_environment(
    environment: Mapping[str, str] = os.environ,
) -> KafkaBus:
    def required(name: str) -> str:
        value = environment.get(name, "").strip()
        if not value:
            raise ValueError("{} is required".format(name))
        return value

    return KafkaBus.from_config(KafkaClientConfig(
        bootstrap_servers=required("ARTIO_ORCHESTRA_KAFKA_BOOTSTRAP_SERVERS"),
        sasl_username=required("ARTIO_ORCHESTRA_KAFKA_SASL_USERNAME"),
        sasl_password=secretenv.require("ARTIO_ORCHESTRA_KAFKA_SASL_PASSWORD", environment),
        ssl_ca_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_CA_LOCATION"),
        ssl_certificate_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_CERTIFICATE_LOCATION"),
        ssl_key_location=required("ARTIO_ORCHESTRA_KAFKA_SSL_KEY_LOCATION"),
        sasl_mechanism=environment.get(
            "ARTIO_ORCHESTRA_KAFKA_SASL_MECHANISM", "SCRAM-SHA-512"
        ),
        client_id="artio-orchestra-dead-letter-operator",
    ))