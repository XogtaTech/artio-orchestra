from io import BytesIO
from types import SimpleNamespace
from typing import Dict, Iterable, List

import pytest

from artio_orchestra_storage import (
    AzureBlobStorageBackend,
    GCSStorageBackend,
    S3StorageBackend,
    StorageLocation,
    StorageRouter,
)


class S3Client:
    def __init__(self) -> None:
        self.objects: Dict[tuple, bytes] = {}

    def put_object(self, Bucket: str, Key: str, Body: bytes) -> dict:
        self.objects[(Bucket, Key)] = Body
        return {"ETag": '"s3-etag"'}

    def get_object(self, Bucket: str, Key: str) -> dict:
        return {"Body": BytesIO(self.objects[(Bucket, Key)])}

    def delete_object(self, Bucket: str, Key: str) -> None:
        del self.objects[(Bucket, Key)]

    def get_paginator(self, operation: str) -> "S3Client":
        assert operation == "list_objects_v2"
        return self

    def paginate(self, Bucket: str, Prefix: str) -> Iterable[dict]:
        contents = [
            {"Key": key, "Size": len(value), "ETag": '"s3-etag"'}
            for (bucket, key), value in self.objects.items()
            if bucket == Bucket and key.startswith(Prefix)
        ]
        return [{"Contents": contents}]


class GCSBlob:
    def __init__(self, name: str, objects: Dict[str, bytes]) -> None:
        self.name = name
        self.objects = objects
        self.etag = "gcs-etag"

    @property
    def size(self) -> int:
        return len(self.objects[self.name])

    def upload_from_string(self, data: bytes) -> None:
        self.objects[self.name] = data

    def download_as_bytes(self) -> bytes:
        return self.objects[self.name]

    def delete(self) -> None:
        del self.objects[self.name]


class GCSClient:
    def __init__(self) -> None:
        self.objects: Dict[str, Dict[str, bytes]] = {}

    def bucket(self, name: str) -> SimpleNamespace:
        objects = self.objects.setdefault(name, {})
        return SimpleNamespace(blob=lambda key: GCSBlob(key, objects))

    def list_blobs(self, name: str, prefix: str) -> Iterable[GCSBlob]:
        objects = self.objects.setdefault(name, {})
        return [GCSBlob(key, objects) for key in objects if key.startswith(prefix)]


class AzureBlob:
    def __init__(self, name: str, objects: Dict[str, bytes]) -> None:
        self.name = name
        self.objects = objects

    def upload_blob(self, data: bytes, overwrite: bool) -> dict:
        assert overwrite is True
        self.objects[self.name] = data
        return {"etag": "azure-etag"}

    def download_blob(self) -> SimpleNamespace:
        return SimpleNamespace(readall=lambda: self.objects[self.name])

    def delete_blob(self) -> None:
        del self.objects[self.name]


class AzureContainer:
    def __init__(self, objects: Dict[str, bytes]) -> None:
        self.objects = objects

    def get_blob_client(self, name: str) -> AzureBlob:
        return AzureBlob(name, self.objects)

    def list_blobs(self, name_starts_with: str) -> List[SimpleNamespace]:
        return [
            SimpleNamespace(name=name, size=len(data), etag="azure-etag")
            for name, data in self.objects.items()
            if name.startswith(name_starts_with)
        ]


class AzureClient:
    def __init__(self) -> None:
        self.objects: Dict[str, Dict[str, bytes]] = {}

    def get_container_client(self, name: str) -> AzureContainer:
        return AzureContainer(self.objects.setdefault(name, {}))


@pytest.mark.parametrize(
    "uri,backend",
    [
        ("s3://artifacts/jobs/result.json", S3StorageBackend(S3Client())),
        ("minio://artifacts/jobs/result.json", S3StorageBackend(S3Client(), "minio")),
        ("gs://artifacts/jobs/result.json", GCSStorageBackend(GCSClient())),
        ("az://artifacts/jobs/result.json", AzureBlobStorageBackend(AzureClient())),
    ],
)
def test_backends_share_object_lifecycle(uri: str, backend: object) -> None:
    router = StorageRouter([backend])

    stored = router.put(uri, b"result")

    assert stored.uri == uri
    assert stored.size == 6
    assert stored.etag
    assert router.get(uri) == b"result"
    assert [item.uri for item in router.list(uri.rsplit("/", 1)[0])] == [uri]
    router.delete(uri)
    assert list(router.list(uri.rsplit("/", 1)[0])) == []


def test_router_rejects_unsafe_or_unregistered_references() -> None:
    router = StorageRouter([S3StorageBackend(S3Client())])

    with pytest.raises(ValueError, match="object key"):
        router.get("s3://artifacts")
    with pytest.raises(ValueError, match="credentials"):
        router.get("s3://user:secret@artifacts/result.json")
    with pytest.raises(ValueError, match="no storage backend"):
        router.get("gs://artifacts/result.json")


def test_location_normalizes_scheme_and_preserves_prefix() -> None:
    location = StorageLocation.parse("S3://artifacts/jobs/2026/")

    assert location.scheme == "s3"
    assert location.container == "artifacts"
    assert location.key == "jobs/2026/"
    assert location.uri == "s3://artifacts/jobs/2026/"