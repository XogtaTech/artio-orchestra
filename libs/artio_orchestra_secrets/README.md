# libs/artio_orchestra_secrets — External Secrets helpers

Uniform mounted-secret access after the **External Secrets Operator** resolves
AWS Secrets Manager, Google Secret Manager, Azure Key Vault, or Vault into a
Kubernetes Secret.

Application configuration carries only `secret://<name>/<key>` references. Mount
each Kubernetes Secret below a common root using its Secret name as the directory
and its keys as files, then construct `MountedSecretStore` with that root. Secret
values are returned as `SecretValue`; its string and representation are redacted,
and callers must explicitly use `reveal_bytes`, `reveal_text`, or `reveal_json`.

The store rejects malformed references, path traversal, and symlinks that resolve
outside the configured mount root. It reads every request from the projected
volume so kubelet/ESO rotations become visible without restarting the process.
It does not call cloud APIs, construct SDK clients, or accept cloud credentials.

Example mount layout:

```text
/var/run/secrets/artio-orchestra/
  artio-orchestra-agent-airflow-metadata/connection
  artio-orchestra-notification-webhooks/webhooks.json
```

Refs: artio-orchestra-kubernetes-deployment § Secrets.
