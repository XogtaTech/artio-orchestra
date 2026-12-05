# ADR 0001: Kafka and PostgreSQL boundaries

- Status: Accepted
- Date: 2026-07-29

## Context

The original specification limited PostgreSQL to each Airflow deployment's
metadata while also requiring production-grade Master persistence. The Master
now has durable registry and dispatch-outbox implementations, and SQLite cannot
provide the shared state required for horizontal control-plane operation.

The original restriction was intended to prevent a database from replacing the
event transport between the trusted Master and distributed Children. Applying
it to all Master persistence blocks that goal without strengthening the trust
boundary.

## Decision

Kafka is the only communication bus between the Master and Children. Work
dispatches, cancellations, outcomes, heartbeats, and future cross-plane events
must use governed Kafka contracts and topic ACLs.

PostgreSQL may persist Master control-plane state and each Airflow deployment's
metadata. It must not be used to poll, queue, or transport Master/Child messages.
Child deployments do not receive network or database credentials for the Master
control-plane PostgreSQL service.

SQLite remains a local development and reference backend, not the production HA
backend.

(Superseded on that last point: Orchestra is now PostgreSQL-only, and the
SQLite stores have been removed. Development and tests run against
PostgreSQL too.)

## Consequences

- Master stores may migrate to a shared PostgreSQL backend without violating the
  Master/Child boundary.
- PostgreSQL transactions may coordinate Master-local state and an outbox, but
  Kafka publication remains asynchronous and at least once.
- Airflow metadata databases remain isolated per Airflow deployment.
- Deployment policy must independently restrict PostgreSQL and Kafka access.
- A direct Child-to-Master-database integration would violate this decision.