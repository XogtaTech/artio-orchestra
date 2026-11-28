# libs/artio_orchestra_storage — object-storage abstraction

One URI-routed interface for S3, GCS, Azure Blob, and S3-compatible MinIO.

`StorageRouter` exposes `put`, `get`, `list`, and `delete` while provider adapters
translate those operations to an injected SDK client:

- `S3StorageBackend` handles `s3://` and can be registered as `minio://` with an
	S3-compatible client and endpoint.
- `GCSStorageBackend` handles `gs://`.
- `AzureBlobStorageBackend` handles `az://`.

The adapters do not create SDK clients or accept credentials. Callers construct
clients with IRSA, Workload Identity, managed identity, or Vault-issued runtime
configuration and inject them at the composition boundary. This keeps cloud
authentication and endpoint selection outside artifact references and outcome
payloads.

Artifact references use `<scheme>://<bucket-or-container>/<object-key>`. Prefix
URIs may omit the object key only for `list`; object operations require one.

Refs: artio-orchestra-kubernetes-deployment § abstractions, artio-orchestra-runtime-launch.
