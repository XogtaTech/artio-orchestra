import json
import re
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlsplit


_SECRET_NAME = re.compile(
    r"^[a-z0-9](?:[-a-z0-9.]*[a-z0-9])?$"
)
_SECRET_KEY = re.compile(r"^[A-Za-z0-9._-]+$")


@dataclass(frozen=True)
class SecretReference:
    name: str
    key: str

    def __post_init__(self) -> None:
        if len(self.name) > 253 or not _SECRET_NAME.fullmatch(self.name):
            raise ValueError("secret name must be a valid Kubernetes resource name")
        if self.key in (".", "..") or not _SECRET_KEY.fullmatch(self.key):
            raise ValueError("secret key must be a valid Kubernetes Secret key")

    @classmethod
    def parse(cls, uri: str) -> "SecretReference":
        parsed = urlsplit(uri)
        if parsed.scheme.lower() != "secret" or not parsed.netloc:
            raise ValueError("secret reference must use secret://<name>/<key>")
        if parsed.query or parsed.fragment or parsed.username or parsed.password:
            raise ValueError("secret reference must not contain credentials, query, or fragment")
        key = parsed.path.lstrip("/")
        return cls(name=parsed.netloc, key=key)

    @property
    def uri(self) -> str:
        return "secret://{}/{}".format(self.name, self.key)


class SecretValue:
    def __init__(self, value: bytes) -> None:
        self._value = value

    def __repr__(self) -> str:
        return "<SecretValue redacted>"

    def __str__(self) -> str:
        return "[REDACTED]"

    def reveal_bytes(self) -> bytes:
        return self._value

    def reveal_text(self, encoding: str = "utf-8") -> str:
        return self._value.decode(encoding)

    def reveal_json(self, encoding: str = "utf-8") -> Any:
        return json.loads(self.reveal_text(encoding))