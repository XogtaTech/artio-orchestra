from typing import Any, Iterable, Mapping, Protocol

from artio_orchestra_storage.models import StorageLocation, StoredObject


class StorageBackend(Protocol):
    @property
    def scheme(self) -> str:
        ...

    def put(self, location: StorageLocation, data: bytes) -> StoredObject:
        ...

    def get(self, location: StorageLocation) -> bytes:
        ...

    def list(self, location: StorageLocation) -> Iterable[StoredObject]:
        ...

    def delete(self, location: StorageLocation) -> None:
        ...


class S3StorageBackend:
    def __init__(self, client: Any, scheme: str = "s3") -> None:
        if not scheme.strip() or ":" in scheme:
            raise ValueError("storage scheme must be a non-empty URI scheme")
        self._client = client
        self._scheme = scheme.lower()

    @property
    def scheme(self) -> str:
        return self._scheme

    def put(self, location: StorageLocation, data: bytes) -> StoredObject:
        self._validate(location, require_key=True)
        response = self._client.put_object(
            Bucket=location.container,
            Key=location.key,
            Body=data,
        )
        return StoredObject(location, len(data), _etag(response))

    def get(self, location: StorageLocation) -> bytes:
        self._validate(location, require_key=True)
        body = self._client.get_object(
            Bucket=location.container, Key=location.key
        )["Body"]
        return body.read() if hasattr(body, "read") else bytes(body)

    def list(self, location: StorageLocation) -> Iterable[StoredObject]:
        self._validate(location)
        paginator = self._client.get_paginator("list_objects_v2")
        for page in paginator.paginate(
            Bucket=location.container, Prefix=location.key
        ):
            for item in page.get("Contents", ()):
                item_location = StorageLocation(
                    self.scheme, location.container, str(item["Key"])
                )
                yield StoredObject(
                    item_location,
                    int(item.get("Size", 0)),
                    _etag(item),
                )

    def delete(self, location: StorageLocation) -> None:
        self._validate(location, require_key=True)
        self._client.delete_object(Bucket=location.container, Key=location.key)

    def _validate(self, location: StorageLocation, require_key: bool = False) -> None:
        if location.scheme != self.scheme:
            raise ValueError("location scheme does not match backend")
        if require_key:
            location.require_key()


class GCSStorageBackend:
    scheme = "gs"

    def __init__(self, client: Any) -> None:
        self._client = client

    def put(self, location: StorageLocation, data: bytes) -> StoredObject:
        blob = self._blob(location)
        blob.upload_from_string(data)
        return StoredObject(location, len(data), getattr(blob, "etag", None))

    def get(self, location: StorageLocation) -> bytes:
        return bytes(self._blob(location).download_as_bytes())

    def list(self, location: StorageLocation) -> Iterable[StoredObject]:
        self._validate(location)
        for blob in self._client.list_blobs(location.container, prefix=location.key):
            item_location = StorageLocation(self.scheme, location.container, blob.name)
            yield StoredObject(
                item_location,
                int(getattr(blob, "size", 0) or 0),
                getattr(blob, "etag", None),
            )

    def delete(self, location: StorageLocation) -> None:
        self._blob(location).delete()

    def _blob(self, location: StorageLocation) -> Any:
        self._validate(location, require_key=True)
        return self._client.bucket(location.container).blob(location.key)

    def _validate(self, location: StorageLocation, require_key: bool = False) -> None:
        if location.scheme != self.scheme:
            raise ValueError("location scheme does not match backend")
        if require_key:
            location.require_key()


class AzureBlobStorageBackend:
    scheme = "az"

    def __init__(self, service_client: Any) -> None:
        self._service_client = service_client

    def put(self, location: StorageLocation, data: bytes) -> StoredObject:
        blob = self._blob(location)
        response = blob.upload_blob(data, overwrite=True)
        return StoredObject(location, len(data), _etag(response))

    def get(self, location: StorageLocation) -> bytes:
        return bytes(self._blob(location).download_blob().readall())

    def list(self, location: StorageLocation) -> Iterable[StoredObject]:
        self._validate(location)
        container = self._service_client.get_container_client(location.container)
        for blob in container.list_blobs(name_starts_with=location.key):
            item_location = StorageLocation(self.scheme, location.container, blob.name)
            yield StoredObject(
                item_location,
                int(getattr(blob, "size", 0) or 0),
                getattr(blob, "etag", None),
            )

    def delete(self, location: StorageLocation) -> None:
        self._blob(location).delete_blob()

    def _blob(self, location: StorageLocation) -> Any:
        self._validate(location, require_key=True)
        container = self._service_client.get_container_client(location.container)
        return container.get_blob_client(location.key)

    def _validate(self, location: StorageLocation, require_key: bool = False) -> None:
        if location.scheme != self.scheme:
            raise ValueError("location scheme does not match backend")
        if require_key:
            location.require_key()


def _etag(response: Mapping[str, Any]) -> Any:
    value = response.get("ETag") or response.get("etag")
    return str(value).strip('"') if value is not None else None