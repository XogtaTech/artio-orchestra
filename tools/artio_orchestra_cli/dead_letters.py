import hashlib
import os
from typing import Dict, List, Mapping

from artio_orchestra_core import ContractCodec, secretenv
from artio_orchestra_kafka import KafkaBus, KafkaClientConfig, MessageBus, TopicNames


def process_dead_letters(
    bus: MessageBus,
    codec: ContractCodec,
    tenant_id: str,
    consumer_group: str,
    limit: int,
    replay: bool = False,
) -> List[Dict[str, object]]:
    if limit < 1:
        raise ValueError("limit must be at least 1")
    records = []
    topic = TopicNames.dead_letters(tenant_id)
    for _ in range(limit):
        record = bus.poll(topic, consumer_group)
        if record is None:
            break
        dead_letter = codec.decode_dead_letter(record.value)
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
    return records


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