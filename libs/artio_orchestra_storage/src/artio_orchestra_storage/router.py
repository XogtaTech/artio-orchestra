from typing import Dict, Iterable

from artio_orchestra_storage.backends import StorageBackend
from artio_orchestra_storage.models import StorageLocation, StoredObject


class StorageRouter:
    def __init__(self, backends: Iterable[StorageBackend]) -> None:
        self._backends: Dict[str, StorageBackend] = {}
        for backend in backends:
            scheme = backend.scheme.lower()
            if scheme in self._backends:
                raise ValueError("duplicate storage backend for {}".format(scheme))
            self._backends[scheme] = backend

    def put(self, uri: str, data: bytes) -> StoredObject:
        location = StorageLocation.parse(uri).require_key()
        return self._backend(location).put(location, data)

    def get(self, uri: str) -> bytes:
        location = StorageLocation.parse(uri).require_key()
        return self._backend(location).get(location)

    def list(self, prefix_uri: str) -> Iterable[StoredObject]:
        location = StorageLocation.parse(prefix_uri)
        return self._backend(location).list(location)

    def delete(self, uri: str) -> None:
        location = StorageLocation.parse(uri).require_key()
        self._backend(location).delete(location)

    def _backend(self, location: StorageLocation) -> StorageBackend:
        try:
            return self._backends[location.scheme]
        except KeyError as error:
            raise ValueError(
                "no storage backend registered for {}".format(location.scheme)
            ) from error