# master/registry — system of record

Authoritative store for everything the platform schedules and runs.

## Holds
- Job definitions (standard fields).
- **Target Environments** (k8s_cluster | cloud_project) — the reusable *where*,
  with endpoints + scoped identity; **agent↔environment is 1:N**.
- Calendars, resource pools, delegation grants.

## What to build here
- Persistence (its own DB), versioning of definitions, referential integrity for
  `target_environment_ref` and dependency graphs.

Refs: artio-orchestra-runtime-launch § Target Environment.

## Implemented foundation

`artio_orchestra_master.registry.EnvironmentRegistry` provides a SQLite-backed reference
store for Target Environments, ordered agent bindings, delegation grants, and
job definitions. It enforces:

- Project ownership for job-to-environment references.
- Existing, same-project job dependencies.
- Acyclic dependency graphs with transaction rollback on invalid updates.
- Optimistic versions for environment and job updates.
- Opaque byte storage for job-owned `extra_attributes`.

Pass a filesystem path for durable local storage or omit it for an isolated
in-memory registry. A production Postgres adapter remains a deployment milestone;
callers should continue to use the registry API rather than SQLite directly.
