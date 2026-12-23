"""Write-once sinks for the evidence archive.

Both keep the contract EvidenceSegmentExporter relies on:

``put_if_absent(uri, payload, sha256=..., object_lock=True)``
    Verifies the digest, then creates the object. An object already at the
    URI is never replaced: if it holds the same bytes the call succeeds (an
    interrupted export finishing its segment), otherwise it raises
    WormViolation.
``get(uri) -> bytes``
    Reads an object back, for restore verification and reconstruction.
``list(prefix) -> iterable of uris``
    Every object whose URI starts with a prefix that ends in ``/``, for
    reading the audit log's anchors without trusting the database's index.

``file://`` writes into a directory, typically a WORM-capable mount (a
SnapLock or similar volume commits a file when it is made read-only, which
this sink does). ``s3://`` uses S3 Object Lock in compliance mode with a
retention period the deployment sets; it needs boto3 (the ``aws`` extra).
"""

import base64
import hashlib
import os
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Callable, Iterator, List, Optional
from urllib.parse import urlparse


class WormViolation(RuntimeError):
    """An object already exists at the URI with different content."""


def _check_digest(payload: bytes, sha256: str) -> None:
    if hashlib.sha256(payload).hexdigest() != sha256:
        raise ValueError("payload does not match its SHA-256 digest")


class FilesystemWormSink:
    """Write-once files under a directory, addressed by ``file://`` URIs."""

    def __init__(self, root: str) -> None:
        self._root = Path(root).resolve()

    def put_if_absent(self, uri: str, payload: bytes, *, sha256: str, object_lock: bool) -> None:
        if not object_lock:
            raise ValueError("the evidence archive writes with object lock only")
        _check_digest(payload, sha256)
        path = self._path(uri)
        if path.exists():
            self._same_or_refuse(path, sha256)
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        temporary = path.with_name(".{}.{}.partial".format(path.name, os.getpid()))
        descriptor = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
        try:
            with os.fdopen(descriptor, "wb") as handle:
                handle.write(payload)
                handle.flush()
                os.fsync(handle.fileno())
            # Read-only before it becomes visible: the commit to WORM on
            # volumes that lock a file when its write permission is removed.
            os.chmod(temporary, 0o444)
            try:
                # link() never replaces an existing name, unlike rename().
                os.link(temporary, path)
            except FileExistsError:
                self._same_or_refuse(path, sha256)
        finally:
            try:
                os.unlink(temporary)
            except FileNotFoundError:
                pass
        directory = os.open(path.parent, os.O_RDONLY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    def get(self, uri: str) -> bytes:
        return self._path(uri).read_bytes()

    def list(self, prefix: str) -> List[str]:
        directory = self._path(prefix)
        base = prefix.rstrip("/")
        return sorted(
            "{}/{}".format(base, path.relative_to(directory).as_posix())
            for path in directory.rglob("*")
            if path.is_file() and not path.name.startswith(".")
        )

    def _path(self, uri: str) -> Path:
        parsed = urlparse(uri)
        if parsed.scheme != "file" or parsed.netloc not in ("", "localhost"):
            raise ValueError("filesystem sink takes file:// URIs")
        # Percent-escapes stay literal: a project id never becomes a path separator.
        path = Path(parsed.path).resolve()
        if self._root != path and self._root not in path.parents:
            raise ValueError("URI is outside the archive directory")
        return path

    @staticmethod
    def _same_or_refuse(path: Path, sha256: str) -> None:
        if hashlib.sha256(path.read_bytes()).hexdigest() != sha256:
            raise WormViolation("{} already exists with different content".format(path))


class S3ObjectLockSink:
    """Write-once S3 objects under Object Lock compliance retention.

    The bucket must have Object Lock enabled. Objects are created with
    ``If-None-Match: *``, so S3 itself refuses to replace one, and with a
    SHA-256 checksum S3 verifies on receipt.
    """

    def __init__(
        self,
        retention_days: int,
        client=None,
        clock: Optional[Callable[[], datetime]] = None,
    ) -> None:
        if retention_days < 1:
            raise ValueError("S3 Object Lock retention must be at least one day")
        if client is None:
            try:
                import boto3
            except ImportError as error:  # pragma: no cover - depends on the extra
                raise RuntimeError(
                    "the s3:// evidence archive needs boto3 (pip install 'artio-orchestra[aws]')"
                ) from error
            client = boto3.client("s3")
        self._client = client
        self._retention = timedelta(days=retention_days)
        self._clock = clock or (lambda: datetime.now(timezone.utc))

    def put_if_absent(self, uri: str, payload: bytes, *, sha256: str, object_lock: bool) -> None:
        if not object_lock:
            raise ValueError("the evidence archive writes with object lock only")
        _check_digest(payload, sha256)
        bucket, key = _s3_location(uri)
        try:
            self._client.put_object(
                Bucket=bucket,
                Key=key,
                Body=payload,
                ChecksumSHA256=base64.b64encode(bytes.fromhex(sha256)).decode("ascii"),
                IfNoneMatch="*",
                ObjectLockMode="COMPLIANCE",
                ObjectLockRetainUntilDate=self._clock() + self._retention,
            )
        except Exception as error:
            code = str(getattr(error, "response", {}).get("Error", {}).get("Code", ""))
            if code not in ("PreconditionFailed", "412", "ConditionalRequestConflict"):
                raise
            if hashlib.sha256(self.get(uri)).hexdigest() != sha256:
                raise WormViolation("{} already exists with different content".format(uri)) from error

    def get(self, uri: str) -> bytes:
        bucket, key = _s3_location(uri)
        return self._client.get_object(Bucket=bucket, Key=key)["Body"].read()

    def list(self, prefix: str) -> Iterator[str]:
        """Needs s3:ListBucket on the bucket, which writing and reading do not."""
        bucket, key = _s3_location(prefix)
        arguments = {"Bucket": bucket, "Prefix": key}
        while True:
            page = self._client.list_objects_v2(**arguments)
            for entry in page.get("Contents", ()):
                yield "s3://{}/{}".format(bucket, entry["Key"])
            if not page.get("IsTruncated"):
                return
            arguments["ContinuationToken"] = page["NextContinuationToken"]


def _s3_location(uri: str):
    parsed = urlparse(uri)
    if parsed.scheme != "s3" or not parsed.netloc or not parsed.path.strip("/"):
        raise ValueError("S3 sink takes s3://bucket/key URIs")
    return parsed.netloc, parsed.path.lstrip("/")


def sink_for(prefix: str, s3_retention_days: Optional[int] = None):
    """The sink for an archive prefix: ``file:///directory`` or ``s3://bucket/prefix``."""
    parsed = urlparse(prefix)
    if parsed.scheme == "file":
        if parsed.netloc not in ("", "localhost") or not parsed.path.startswith("/"):
            raise ValueError("a file:// archive prefix names an absolute directory")
        return FilesystemWormSink(parsed.path)
    if parsed.scheme == "s3":
        if not parsed.netloc:
            raise ValueError("an s3:// archive prefix names a bucket")
        if not s3_retention_days:
            raise ValueError("an s3:// archive needs an Object Lock retention period in days")
        return S3ObjectLockSink(s3_retention_days)
    raise ValueError("the archive prefix must be a file:// or s3:// URI")
