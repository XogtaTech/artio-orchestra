# ADR 0003: Tenant is a routing label, not an authenticated identity

- Status: Accepted
- Date: 2026-09-09

## Context

Tenant is the outermost isolation boundary in Raaga. Every topic name begins
with it — `raaga.<tenant>.<project>.work.dispatch`, `raaga.<tenant>.outcomes`,
`raaga.<tenant>.dead-letter` — so two customers sharing a bus are separated by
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

**What remains open, and is accepted for now.** The master still accepts any
tenant a caller names, because it has nothing to check the name against.
Closing that needs one of two design changes, both larger than this one:

- carry tenant in the `Principal` — a claim in the JWT and a header in the
  header mode — and check it the way `authorize_project` checks projects; or
- introduce a `Project` entity that binds project to tenant once, and refuse
  any later assertion that disagrees, as `dataset_registry` already does for
  datasets.

Until then the residual is that a caller may cause dispatches to be published
to a topic named for a tenant that is not theirs. With the agent-side checks
in place no agent of that tenant will act on them, so the consequence is
unroutable traffic and dead letters rather than execution or disclosure. That
is a nuisance, not a data-exposure path, which is why it is recorded here
rather than fixed in haste.

The second bullet is the cheaper of the two and does not touch the identity
model; it is the recommended next step if Raaga is deployed with more than one
tenant on a bus.
