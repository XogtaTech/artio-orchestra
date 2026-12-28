from dataclasses import dataclass
from typing import Dict


@dataclass(frozen=True)
class KafkaClientConfig:
    bootstrap_servers: str
    sasl_username: str = ""
    sasl_password: str = ""
    ssl_ca_location: str = ""
    ssl_certificate_location: str = ""
    ssl_key_location: str = ""
    sasl_mechanism: str = "SCRAM-SHA-512"
    client_id: str = "artio-orchestra"
    security_protocol: str = "SASL_SSL"
    #: How long a message is tried before publishing it fails; 0 is
    #: librdkafka's own, five minutes. The process stands still meanwhile.
    delivery_timeout_seconds: int = 0

    def __post_init__(self) -> None:
        for name in ("bootstrap_servers", "client_id"):
            if not getattr(self, name).strip():
                raise ValueError("{} is required".format(name))
        if self.security_protocol not in {"PLAINTEXT", "SSL", "SASL_PLAINTEXT", "SASL_SSL"}:
            raise ValueError("unsupported security protocol: {}".format(self.security_protocol))
        if self.security_protocol.startswith("SASL"):
            for name in ("sasl_username", "sasl_password"):
                if not getattr(self, name).strip():
                    raise ValueError("{} is required".format(name))
        if self.security_protocol.endswith("SSL"):
            for name in ("ssl_ca_location", "ssl_certificate_location", "ssl_key_location"):
                if not getattr(self, name).strip():
                    raise ValueError("{} is required".format(name))
        if self.sasl_mechanism not in {"SCRAM-SHA-256", "SCRAM-SHA-512"}:
            raise ValueError("unsupported SASL mechanism: {}".format(self.sasl_mechanism))

    def common_properties(self) -> Dict[str, object]:
        properties = {
            "bootstrap.servers": self.bootstrap_servers,
            "client.id": self.client_id,
            "security.protocol": self.security_protocol,
        }
        if self.security_protocol.startswith("SASL"):
            properties.update({
                "sasl.mechanism": self.sasl_mechanism,
                "sasl.username": self.sasl_username,
                "sasl.password": self.sasl_password,
            })
        if self.security_protocol.endswith("SSL"):
            properties.update({
                "ssl.ca.location": self.ssl_ca_location,
                "ssl.certificate.location": self.ssl_certificate_location,
                "ssl.key.location": self.ssl_key_location,
            })
        return properties

    def producer_properties(self) -> Dict[str, object]:
        return {
            **self.common_properties(),
            "enable.idempotence": True,
            "acks": "all",
            "compression.type": "zstd",
            **({"message.timeout.ms": self.delivery_timeout_seconds * 1000} if self.delivery_timeout_seconds else {}),
        }

    def consumer_properties(self, consumer_group: str) -> Dict[str, object]:
        if not consumer_group.strip():
            raise ValueError("consumer_group is required")
        return {
            **self.common_properties(),
            "group.id": consumer_group,
            "enable.auto.commit": False,
            "auto.offset.reset": "earliest",
            "isolation.level": "read_committed",
        }
