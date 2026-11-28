# ADR 0003: Tenant is a routing label, not an authenticated identity

- Status: Accepted
- Date: 2026-09-09

## Context

Tenant is the outermost isolation boundary in Artio Orchestra. Every topic name begins
with it — `artio-orchestra.<tenant>.<project>.work.dispatch`, `artio-orchestra.<tenant>.outcomes`,
`artio-orchestra.<tenant>.dead-letter` — so two customers sharing a bus are separated by
the tenant segment and by nothing else.

It is not, however, part of anyone's identity. A `Principal` is a subject, a
set of projects and a set of roles. `authorize_project` checks the project
against that set, and there is no equivalent for tenant because there is
nothing to check against: no `Principal` field holds one, and no project
record binds one — `project_id` is a free string on every table, with no
`Project` entity anywhere in the master.

So a tenant id reaches the system only as an ordinary field inside a request
body or a message, written by whoever composed it. `ScheduleInput.tenant_id`
is caller-supplied and becomes `ScheduledJob.tenant_id`, which the dispatcher
uses to address `TopicNames.work(...)`.

The stores do enforce internal *consistency* — a dataset's tenant cannot
change, a version's must match its dataset's, an evidence event's must match
its artifact's. That is consistency among facts the same caller asserted, not
authorisation of the first assertion.

This mattered because the agent trusted the field. `WorkConsumer` checked the
record key against the project and the envelope target against its own agent
id, and never the tenant, so a dispatch naming a foreign tenant that reached
an agent's work topic was executed with that agent's credentials, inside that
agent's network. `OutcomeReporter` then addressed the result as
`TopicNames.outcomes(work.envelope.tenant_id)` — the tenant named in the
message — so the job's error text, outputs, metrics, artifact references and
produced datasets were published to that foreign tenant's outcome topic. A
field chosen by the message's author decided who received the answer.

`CancellationConsumer` had always compared an arriving command's tenant with
its own. The check was present on the command that stops a job and absent on
the one that starts one.

## Decision

**Tenant is treated as a claim wherever it arrives, and as a fact only where a
component knows its own.**

1. `WorkConsumer` refuses a dispatch whose tenant is not its own, alongside
   the existing project and target checks. A refused dispatch is quarantined
   in the agent's *own* dead-letter topic.

2. `OutcomeReporter` is constructed with the agent's tenant and addresses
   every outcome to it. The tenant is a required keyword argument rather than
   a defaulted one: a default would be a silent choice of blast radius made by
   whoever omitted the argument. Routing is therefore never derived from
   message content, independent of whether the consumer's check ran.

Both are pinned by `tests/unit/test_agent_tenant_isolation.py`, which asserts
the positive property as well as the negative one — an agent that refused
every dispatch would satisfy "does not run foreign work" perfectly.

## Consequences

The exposure is closed: an agent will not run another tenant's work, and no
message can redirect an outcome.

**The master side, since closed.** This ADR first recorded as accepted that
the master would go on taking any tenant a caller named, because it had
nothing to check the name against, and it offered two ways out: carry tenant
in the `Principal`, or introduce a `Project` entity binding project to tenant.
The second is now done — `artio_orchestra_master.project_registry` — and this section
records what it does and does not achieve.

A project's tenant is a row in `projects`, written by the first request that
names one and unchanged after that. Every builder in the API — `_dataset`,
`_dataset_version`, `_artifact`, `_evidence_event`, `_ocds_profile`,
`_scheduled_job` — binds before constructing its domain object, and a request
naming a different tenant is refused with 409. The binding is per project, so
one master still serves many tenants.

The check sits in the builders rather than in the nine endpoints that call
them because a tenth endpoint is the failure mode: a per-endpoint list is one
somebody has to remember to extend, and forgetting is silent — the endpoint
works, the object is stored, and the tenant is a claim again. A route that
wants a `Dataset` has to build one, so the check sits where the type system
already forces callers through. `projects` is a required argument on each
builder for the same reason, and `test_every_builder_binds` reads the builders
out of the source so a new one is covered on the day it is written.

`bind` inserts with `ON CONFLICT DO NOTHING` and then reads, rather than
reading and then inserting. Two requests naming different tenants for a
project that does not exist yet can interleave; with the obvious ordering both
find no row, both insert, and the tenant that ends up bound is whichever
committed second — so a caller told they were refused may still have had their
tenant recorded. There is a threaded test for this, because it is the property
the class exists for and it must not depend on timing.

**What this is, honestly.** Trust on first use. It closes the case this ADR
was written about: a caller authorised for a project can no longer route that
project's dispatches onto another tenant's topic, because the project already
belongs to one. It does not authenticate the *first* assertion — whoever
creates a project chooses its tenant, and only a tenant claim in the
`Principal` fixes that. What the binding changes is that such a claim is now
checkable: tenant is a stored property of a project, so comparing it to a
token claim is a small change, where before there was nothing to compare
against. `projects.bound_by` records who made the first assertion, which is
the useful thing to keep while it remains unauthenticated.

**Migration.** Existing deployments need nothing. The table is created
idempotently on both backends (`projects` is a PostgreSQL schema component),
and a project that predates it binds on its next request — which, since that
request carries the tenant the project has always used, records the right
answer.
