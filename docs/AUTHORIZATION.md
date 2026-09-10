# Who may change what

Two tiers, on top of the project scoping that was already there.

An **administrator** decides where jobs may run, which identity an environment
may assume, how much concurrency a project has, and which days count as
business days. An **operator** defines jobs, schedules them, requests runs,
cancels them, and records governance evidence.

The test is not read against write — an operator writes a great deal. It is
whether a change alters the behaviour of jobs somebody else wrote. Repointing
an environment does. Editing your own job does not.

## What each tier may do

| | Administrator | Operator |
|---|---|---|
| Register or update a **target environment** | ✓ | |
| Add or remove a **delegation grant** | ✓ | |
| Set a **resource** pool's capacity | ✓ | |
| Create or update a **business calendar**, seed a preset | ✓ | |
| Define and update **jobs** | ✓ | ✓ |
| Create, update and delete **schedules** | ✓ | ✓ |
| Request and cancel **runs**, publish **events** | ✓ | ✓ |
| Datasets, OCDS profiles, governance evidence, reports | ✓ | ✓ |
| Read any of the above, within their projects | ✓ | ✓ |

Reading is not restricted beyond the project scoping `authorize_project`
already applies. An operator who may not repoint an environment still has to
see which one their job runs in.

Business calendars sit with the administrator because a calendar is shared by
every schedule that names it, so changing one moves jobs whose authors did not
touch them — the same test as an environment.

## Configuring it

    RAAGA_ADMIN_ROLE=raaga-admins

Required. **Unset means nobody holds the role**, and every settings change
refuses with a message naming the variable. The other reading — no role
configured means no restriction — would mean a deployment that authenticates
every operator still lets each of them repoint a production cluster.

Holding the administrator role implies the write role. Without that, somebody
placed in the admin group and nothing else would be refused by the write check
first, with a message about a write role that sends an administrator looking
for the wrong problem.

### Where the role comes from

**`RAAGA_AUTH_MODE=jwt` or `jwks`** — from the token. The claims read are
`roles`, `role`, `groups` and `group`, in that order, and the first that
carries anything wins. `groups` is included because an enterprise IdP usually
emits membership under that name, and a deployment should not have to remap a
claim to name its administrators. Matching is case-insensitive.

**`RAAGA_AUTH_MODE=header`** (the default) — from
`X-Raaga-Operator-Roles`, comma separated:

    X-Raaga-Operator-ID: alice@corp.example
    X-Raaga-Project-ID: finance
    X-Raaga-Operator-Roles: raaga-admins

`operator` is always present, so the write role behaves exactly as it did
before this header existed; the administrator role has to be named.

This is not a new piece of trust — header mode already takes the operator and
the project from headers the caller writes, and is documented as being for a
network where something in front has established who is calling. A deployment
that wants roles it can verify uses `jwt` or `jwks`, where they arrive in a
signed token.

## Where it is enforced

In `audit_mutations`, the middleware every mutation already passes through,
alongside the write-role check. Two reasons for putting it there rather than
on each route: it is one decision in one place, and a request refused for role
still reaches the audit line. An operator who tried to repoint a production
environment is something the audit trail should carry, not something that
vanishes because it did not succeed.

Routes are classified in `SETTINGS_ROUTES` by path template and method, and
matched by asking the router which route a request hits — middleware runs
before routing, so the concrete path has to be resolved back to its template.

Unlike snook-api, a route **not** in the table is not treated as a setting.
The default differs because the situation does: Raaga already refuses every
mutation from a principal without the write role, so an unclassified route is
guarded at the operator tier rather than unguarded. Defaulting it to
administrator would mean a new endpoint silently stops working for everybody
who is not one, which in a scheduler is an outage rather than a bug report.
What keeps that honest is that the table is small, explicit, and asserted by
`tests/unit/test_settings_authorization.py` to consist of routes that exist
and that actually refuse an operator when called.
