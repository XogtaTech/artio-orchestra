from dataclasses import dataclass
from typing import Optional
from urllib.parse import urlsplit


@dataclass(frozen=True)
class StorageLocation:
    scheme: str
    container: str
    key: str

    @classmethod
    def parse(cls, uri: str) -> "StorageLocation":
        parsed = urlsplit(uri)
        if not parsed.scheme or not parsed.netloc:
            raise ValueError("storage URI must include a scheme and container")
        if parsed.query or parsed.fragment or parsed.username or parsed.password:
            raise ValueError("storage URI must not contain credentials, query, or fragment")
        return cls(
            scheme=parsed.scheme.lower(),
            container=parsed.netloc,
            key=parsed.path.lstrip("/"),
        )

    def require_key(self) -> "StorageLocation":
        if not self.key:
            raise ValueError("storage object URI must include an object key")
        return self

    @property
    def uri(self) -> str:
        suffix = "/{}".format(self.key) if self.key else ""
        return "{}://{}{}".format(self.scheme, self.container, suffix)


@dataclass(frozen=True)
class StoredObject:
    location: StorageLocation
    size: int
    etag: Optional[str] = None

    @property
    def uri(self) -> str:
        return self.location.uri