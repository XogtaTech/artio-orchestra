# ADR 0002: Opt-in PostgreSQL transport fallback and shared agent journal

Date: 2026-08-24

## Context

ADR 0001 fixed the invariant that Kafka is the only Master↔Child
communication bus. That boundary remains correct for Kafka-operating
workspaces, but it made Artio Orchestra undeployable for a class of prospects the
product explicitly targets: enterprises with mature PostgreSQL operations
and no Kafka platform. It also pinned each agent to one replica, because
the execution journal was a process-local SQLite file on a `ReadWriteOnce`
claim that could not be shared or failed over.

## Decision

Two opt-in capabilities are added without changing the default topology:

1. **`ARTIO_ORCHESTRA_TRANSPORT=postgres`.** Both Master and Agent can run the same
   `MessageBus` contract (`publish` / `poll` / `acknowledge`) over
   PostgreSQL tables instead of Kafka topics (`PostgresBus`). Kafka remains
   the default and the reference transport; the database bus is an explicit
   deployment choice wired through both Helm charts via a secret-backed
   DSN (`bus.postgres`). PostgreSQL never becomes the bus implicitly: if
   the variable is absent, behavior is byte-for-byte identical to before.

2. **Shared agent execution journal.** In postgres transport mode the agent
   execution journal lives in PostgreSQL (`PostgresExecutionStore`) next to
   the bus tables, so multiple replicas of one logical agent (same
   `agent_id`) compete for work and fail over for each other. The bus gives
   this its correctness property: replicas of a group claim records one at
   a time under expiring leases, a topic's offsets become visible in order,
   acknowledgements commit only up to the first unacknowledged message, refused completions redeliver, and expired
   leases release records back — at-least-once with no skips, deduplicated
   downstream by dispatch message ID.

The agent chart enforces `replicas: 1` when transport is `kafka` (one
consumer per single-partition topic) and permits more only in postgres
mode, where per-pod state is deliberately ephemeral.

## Consequences

- The phrase "Kafka is the only communication bus" is amended to
  "Kafka by default; the database bus is an explicit, secret-backed
  deployment option with identical contracts." Everything else in ADR 0001
  stands, including "PostgreSQL must never transport work implicitly."
- In postgres mode, all agent-owned state is shared: execution journal,
  consumer-retry history, and synchronous-invocation result caches live in
  PostgreSQL keyed by record identity, so pod reschedules and failovers
  preserve retry budgets and in-flight invocation outcomes.
- Ordering under multi-replica postgres mode is per-record at-least-once,
  not global FIFO across replicas — the same guarantee Kafka gives with
  partitioned topics, and downstream correlation keys (message IDs) are
  unaffected.
