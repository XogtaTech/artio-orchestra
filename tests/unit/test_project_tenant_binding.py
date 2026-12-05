"""A project belongs to one tenant, and the first request that says so fixes it.

ADR 0003 recorded what the agent-side fix did not reach. Tenant is the
outermost isolation boundary — every topic name begins with it — and it is
authenticated nowhere: a Principal is a subject, projects and roles, so
`authorize_project` has something to check a project against and there was no
equivalent for tenant, because nothing held one.

The consequence at the master was that a caller authorised for a project could
name any tenant for it, and `ScheduledJob.tenant_id` is what the dispatcher
hands to `TopicNames.work` and `TopicNames.control`. The project's work went
to whichever tenant's topic the request asked for.

`PostgresProjectRegistry` makes the tenant a stored property of the project, and
every builder in the API binds before constructing a domain object. This is
trust-on-first-use and the tests say so in both directions: a project cannot
be re-tenanted, and the first assertion is not authenticated — it is recorded,
with who made it.
"""

from concurrent.futures import ThreadPoolExecutor

import pytest
from fastapi.testclient import TestClient

from artio_orchestra_master.api import create_api
from artio_orchestra_master.project_registry import PostgresProjectRegistry, TenantMismatch


def headers(project_id: str = "finance", operator_id: str = "rajesh"):
    return {"X-Artio-Orchestra-Project-ID": project_id, "X-Artio-Orchestra-Operator-ID": operator_id,
            "X-Artio-Orchestra-Operator-Roles": "artio-orchestra-admins"}


def dataset_payload(tenant_id: str = "xogta", dataset_id: str = "finance.ledger"):
    return {
        "dataset_id": dataset_id,
        "tenant_id": tenant_id,
        "name": "Finance ledger",
        "owner_id": "finance-owner",
        "steward_id": "finance-data",
        "retention_days": 2555,
        "tags": ["finance"],
    }


# ── the registry itself ───────────────────────────────────────────────────────

def test_the_first_assertion_binds_and_later_ones_must_agree(postgres_dsn) -> None:
    projects = PostgresProjectRegistry(postgres_dsn)

    assert projects.bind("finance", "xogta", "alice") == "xogta"
    # Same tenant from a different operator is not a conflict; it is the
    # ordinary case, which every subsequent request in a project's life is.
    assert projects.bind("finance", "xogta", "bob") == "xogta"

    with pytest.raises(TenantMismatch, match="belongs to tenant 'xogta'"):
        projects.bind("finance", "rival", "mallory")

    # And the refusal did not damage the binding on its way out.
    assert projects.tenant_of("finance") == "xogta"


def test_a_blank_tenant_cannot_be_bound(postgres_dsn) -> None:
    """An empty tenant would make every topic name collapse to a shared prefix."""
    projects = PostgresProjectRegistry(postgres_dsn)

    for blank in ("", "   "):
        with pytest.raises(ValueError, match="tenant id is required"):
            projects.bind("finance", blank)

    assert projects.tenant_of("finance") is None


def test_two_tenants_racing_for_a_new_project_do_not_both_win(postgres_dsn) -> None:
    """The check-then-write ordering would let both callers pass.

    Two requests naming different tenants for a project that does not exist
    yet can interleave. Read-then-insert has both find nothing, both insert,
    and the tenant that ends up bound is whichever transaction committed
    second — so the caller who was refused may still have had their tenant
    recorded. Insert-then-read cannot do that: one insert takes effect and
    both callers read the same row.

    This is the property the whole class exists for, so it must not be a
    matter of timing.
    """
    projects = PostgresProjectRegistry(postgres_dsn)

    def claim(tenant: str):
        try:
            return projects.bind("contested", tenant, tenant + "-operator")
        except TenantMismatch:
            return None

    with ThreadPoolExecutor(max_workers=2) as pool:
        results = list(pool.map(claim, ["xogta", "rival"]))

    winners = [r for r in results if r is not None]
    assert len(winners) == 1, "both callers were told they had bound the project"
    assert projects.tenant_of("contested") == winners[0]


def test_the_binding_records_who_made_it(postgres_dsn) -> None:
    """First-use is not authenticated, so who asserted it is what there is to keep."""
    projects = PostgresProjectRegistry(postgres_dsn)
    projects.bind("finance", "xogta", "alice")

    row = projects._connection.execute(
        "SELECT bound_by, bound_at FROM projects WHERE project_id = %s", ("finance",)
    ).fetchone()

    assert row["bound_by"] == "alice"
    assert row["bound_at"]


# ── through the API, which is where it matters ────────────────────────────────

def test_the_api_refuses_a_dataset_naming_a_foreign_tenant(postgres_dsn) -> None:
    projects = PostgresProjectRegistry(postgres_dsn)
    client = TestClient(create_api(projects=projects))

    first = client.post("/projects/finance/datasets", headers=headers(),
                        json=dataset_payload("xogta"))
    assert first.status_code == 201

    stolen = client.post("/projects/finance/datasets", headers=headers(),
                         json=dataset_payload("rival", "finance.other"))

    assert stolen.status_code == 409, (
        "a second tenant claimed a project that already belongs to one")
    assert "rival" in stolen.json()["detail"]
    assert projects.tenant_of("finance") == "xogta"


def test_the_api_refuses_a_schedule_naming_a_foreign_tenant(postgres_dsn) -> None:
    """The one that decides where work is published.

    A ScheduledJob's tenant_id becomes TopicNames.work(tenant, project), so
    before the binding this was the field that chose whose agents were asked
    to run a project's jobs.
    """
    projects = PostgresProjectRegistry(postgres_dsn)
    projects.bind("finance", "xogta", "setup")
    client = TestClient(create_api(projects=projects))

    response = client.post(
        "/projects/finance/jobs/daily-ledger/schedule",
        headers=headers(),
        json={"tenant_id": "rival", "child_airflow_ref": "finance-child",
              "environment_name": "production", "dependency_logic": "ALL"},
    )

    assert response.status_code == 409
    assert "rival" in response.json()["detail"]


def test_the_binding_is_remembered_across_requests(postgres_dsn) -> None:
    """The positive half.

    A registry that refused every second request would satisfy the tests above
    and make the product unusable, so this checks the ordinary case: the same
    tenant, again and again, is fine.
    """
    projects = PostgresProjectRegistry(postgres_dsn)
    client = TestClient(create_api(projects=projects))

    for i in range(3):
        response = client.post("/projects/finance/datasets", headers=headers(),
                               json=dataset_payload("xogta", "finance.ledger.%d" % i))
        assert response.status_code == 201, response.text


def test_two_projects_may_hold_different_tenants(postgres_dsn) -> None:
    """The binding is per project, not a single tenant for the whole master."""
    projects = PostgresProjectRegistry(postgres_dsn)

    assert projects.bind("finance", "xogta") == "xogta"
    assert projects.bind("logistics", "rival") == "rival"
    assert projects.tenant_of("finance") == "xogta"


def test_every_builder_binds() -> None:
    """Read out of the source, so a builder added later is covered too.

    The bind sits in the builders rather than in the endpoints because a tenth
    endpoint is the failure mode — a per-endpoint check is a list somebody has
    to remember to extend, and forgetting is silent. That reasoning only holds
    while every builder actually binds, which is what this checks.
    """
    import ast
    import inspect

    import artio_orchestra_master.api as api

    source = inspect.getsource(api)
    tree = ast.parse(source)
    builders = {
        "_dataset", "_dataset_version", "_artifact", "_evidence_event",
        "_ocds_profile", "_scheduled_job",
    }
    seen = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.FunctionDef) or node.name not in builders:
            continue
        seen.add(node.name)
        body = ast.dump(node)
        assert "projects" in {a.arg for a in node.args.args}, (
            "%s does not take the project registry" % node.name)
        assert "'bind'" in body, (
            "%s builds a domain object without binding its tenant" % node.name)

    assert seen == builders, "a builder has been renamed: %s" % (builders - seen)
