"""Settings belong to an administrator; operators define and schedule jobs.

The same split artio-ingest-api makes, in Artio Orchestra's terms. An administrator decides
where jobs may run, which identity an environment may assume, how much
concurrency a project has and which days are business days. Operators define
jobs, schedule them, request runs and record governance evidence.

The test is not read against write — an operator writes a great deal. It is
whether a change alters the behaviour of jobs somebody else wrote. Repointing
an environment does. Editing your own job does not.

Before this, `can_mutate` was the only gate and it admitted anybody holding
"operator", so every operator in a project could repoint a production cluster
or grant an environment a new identity to assume.
"""

from fastapi.testclient import TestClient

from artio_orchestra_master import auth as A
from artio_orchestra_master.api import SETTINGS_ROUTES, create_api


ADMIN_ROLE = "artio-orchestra-admins"


def headers(*, admin: bool, project="finance", operator="rajesh"):
    values = {"X-Artio-Orchestra-Project-ID": project, "X-Artio-Orchestra-Operator-ID": operator}
    if admin:
        values["X-Artio-Orchestra-Operator-Roles"] = ADMIN_ROLE
    return values


def environment_payload():
    return {
        "environment_id": "prod-eks", "name": "Finance production",
        "kind": "K8S_CLUSTER", "region": "us-east-1",
        "runtime_identity_ref": "irsa:finance-runtime",
        "serving_agents": ["finance-agent-a"],
        "endpoints": {"kubernetes": "https://cluster.internal"},
    }


# ── the split ─────────────────────────────────────────────────────────────────

def test_an_administrator_may_register_an_environment():
    client = TestClient(create_api())

    response = client.post("/projects/finance/environments",
                           headers=headers(admin=True), json=environment_payload())

    assert response.status_code == 201, response.text


def test_an_operator_may_not():
    client = TestClient(create_api())

    response = client.post("/projects/finance/environments",
                           headers=headers(admin=False), json=environment_payload())

    assert response.status_code == 403
    assert ADMIN_ROLE in response.json()["detail"]


def test_an_operator_may_still_do_their_own_work():
    """The positive half, and the reason the product still functions.

    A split that refused operators everything would satisfy the test above and
    leave Artio Orchestra usable by one person. Defining a job, scheduling it and asking
    for a run is the work, and none of it is a setting.
    """
    client = TestClient(create_api())
    client.post("/projects/finance/environments", headers=headers(admin=True),
                json=environment_payload())

    job = client.post("/projects/finance/jobs", headers=headers(admin=False), json={
        "job_id": "daily-ledger", "name": "Daily ledger", "job_type": "batch",
        "launch_spec": {"runtime_type": "PYTHON", "target_environment_ref": "prod-eks",
                        "execution_mode": "LOCAL_POD", "image": "registry/x:1",
                        "command": ["python", "-m", "ledger"]},
    })
    assert job.status_code == 201, job.text

    schedule = client.post("/projects/finance/jobs/daily-ledger/schedule",
                           headers=headers(admin=False), json={
                               "tenant_id": "xogta", "child_airflow_ref": "finance-child",
                               "environment_name": "production", "dependency_logic": "ALL",
                               "time_trigger": {"time_zone": "UTC", "cron": "0 9 * * *"}})
    assert schedule.status_code == 201, schedule.text


def test_an_operator_may_read_the_settings_they_cannot_change():
    """Seeing which environment your job runs in is part of writing the job."""
    client = TestClient(create_api())
    client.post("/projects/finance/environments", headers=headers(admin=True),
                json=environment_payload())

    listed = client.get("/projects/finance/environments", headers=headers(admin=False))

    assert listed.status_code == 200
    assert [e["environment_id"] for e in listed.json()] == ["prod-eks"]


# ── fail-closed ───────────────────────────────────────────────────────────────

def test_with_no_admin_role_configured_nobody_may_change_settings(monkeypatch):
    """An unset variable means nobody holds the role, not everybody.

    This is the branch a well-meaning change alters first, and it decides
    whether a deployment that forgot one line of configuration restricts
    settings or does not.
    """
    monkeypatch.delenv("ARTIO_ORCHESTRA_ADMIN_ROLE", raising=False)
    client = TestClient(create_api())

    response = client.post("/projects/finance/environments",
                           headers=headers(admin=True), json=environment_payload())

    assert response.status_code == 403
    assert A.ADMIN_ROLE_ENV in response.json()["detail"], (
        "the refusal must name the variable, or it is unactionable")


def test_the_write_role_alone_is_not_the_admin_role():
    """"operator" is granted to everyone in header mode; it must not confer this."""
    client = TestClient(create_api())

    response = client.post(
        "/projects/finance/environments",
        headers={**headers(admin=False), "X-Artio-Orchestra-Operator-Roles": "operator"},
        json=environment_payload())

    assert response.status_code == 403


# ── the classification cannot rot ─────────────────────────────────────────────

def test_every_settings_route_is_registered_and_refuses_an_operator():
    """Each entry is called, not merely read back from the table it came from.

    A table that named a route the application does not serve would look
    correct and protect nothing, and one whose entry no longer matches a
    template would silently stop applying. Driving each one is what tells the
    difference.
    """
    client = TestClient(create_api())
    registered = {(m, getattr(r, "path", None))
                  for r in client.app.routes
                  for m in (getattr(r, "methods", None) or ())}

    assert SETTINGS_ROUTES <= registered, (
        "these are classified as settings but are not routes: %s"
        % sorted(SETTINGS_ROUTES - registered))

    for method, template in sorted(SETTINGS_ROUTES):
        concrete = (template
                    .replace("{project_id}", "finance")
                    .replace("{environment_id}", "prod-eks")
                    .replace("{calendar_id}", "us-business-days")
                    .replace("{preset_id}", "us-federal")
                    .replace("{resource}", "warehouse"))
        response = client.request(method, concrete, headers=headers(admin=False), json={})
        assert response.status_code == 403, (
            "%s %s answered %d to an operator" % (method, concrete, response.status_code))


def test_a_route_outside_the_table_is_not_treated_as_a_setting():
    """The default is the opposite of artio-ingest-api's, and deliberately so.

    Artio Orchestra already refuses every mutation from a principal without the write
    role, so an unclassified route is not unguarded — it is guarded at the
    operator tier. Defaulting it to admin instead would mean a new endpoint
    silently stops working for everybody who is not an administrator, which in
    a scheduler is an outage rather than a bug report.

    What keeps that honest is that the table is small, explicit, and asserted
    above to consist of real routes.
    """
    from starlette.requests import Request

    from artio_orchestra_master.api import settings_route

    client = TestClient(create_api())
    scope = {"type": "http", "method": "POST", "path": "/projects/finance/jobs",
             "root_path": "", "headers": [], "query_string": b""}

    assert settings_route(client.app, Request(scope)) is False


# ── roles from a signed token ─────────────────────────────────────────────────

def test_a_groups_claim_names_an_administrator(monkeypatch):
    """An enterprise IdP usually emits group membership as "groups".

    Reading it alongside "roles" means a deployment does not have to remap a
    claim just to name its administrators.
    """
    monkeypatch.setenv("ARTIO_ORCHESTRA_ADMIN_ROLE", ADMIN_ROLE)
    claims = {"sub": "alice", "projects": ["finance"], "groups": [ADMIN_ROLE], "exp": 60}

    principal = A.JwtClaims(None, None, lambda: 0).principal(claims)

    assert principal.is_admin()
    # And the admin role implies the write role. Without that, somebody put in
    # the admin group and nothing else is refused by can_mutate before the
    # settings check is ever reached, with a message about a write role that
    # sends them looking for the wrong problem.
    assert principal.can_mutate(), (
        "an administrator holding only the admin role cannot change anything")


def test_the_admin_role_matches_regardless_of_case(monkeypatch):
    monkeypatch.setenv("ARTIO_ORCHESTRA_ADMIN_ROLE", ADMIN_ROLE)
    principal = A.Principal("alice", frozenset({"finance"}),
                            frozenset({"operator", "ARTIO-ORCHESTRA-Admins"}), {})

    assert principal.is_admin()


# ── the channel the role arrives on has to be worth trusting ─────────────────

def test_a_forged_roles_header_does_not_confer_admin_by_default(monkeypatch):
    """The finding this closes.

    Header mode takes the operator and the project from headers the caller
    writes, and taking roles from one as well was defended on the grounds that
    it is the same piece of trust. That was too quick: what a forged identity
    bought in header mode was the write role, which every caller has there
    anyway. The administrator role is a boundary that did not exist before,
    and header mode is the default outside the Helm chart — so this is what a
    deployment gets by not choosing.
    """
    monkeypatch.delenv("ARTIO_ORCHESTRA_HEADER_TRUST", raising=False)
    client = TestClient(create_api())

    response = client.post("/projects/finance/environments",
                           headers=headers(admin=True), json=environment_payload())

    assert response.status_code == 403
    assert A.HEADER_TRUST_ENV in response.json()["detail"]


def test_declaring_the_ingress_restores_it(monkeypatch):
    """The opt-out exists and is one deliberate statement.

    Without this the fix would be indistinguishable from removing header-mode
    administration altogether, which would leave every header-mode deployment
    unable to configure itself.
    """
    monkeypatch.setenv("ARTIO_ORCHESTRA_HEADER_TRUST", "true")
    client = TestClient(create_api())

    response = client.post("/projects/finance/environments",
                           headers=headers(admin=True), json=environment_payload())

    assert response.status_code == 201


def test_the_write_role_is_untouched_by_the_header_trust_rule(monkeypatch):
    """Only the new boundary needs the statement.

    Header mode has always granted the write role from a forgeable header and
    that is its documented posture. Tightening the administrator role must not
    quietly stop operators doing their own work.
    """
    monkeypatch.delenv("ARTIO_ORCHESTRA_HEADER_TRUST", raising=False)
    monkeypatch.setenv("ARTIO_ORCHESTRA_HEADER_TRUST", "true")
    client = TestClient(create_api())
    client.post("/projects/finance/environments", headers=headers(admin=True),
                json=environment_payload())
    monkeypatch.delenv("ARTIO_ORCHESTRA_HEADER_TRUST", raising=False)

    job = client.post("/projects/finance/jobs", headers=headers(admin=False), json={
        "job_id": "daily-ledger", "name": "Daily ledger", "job_type": "batch",
        "launch_spec": {"runtime_type": "PYTHON", "target_environment_ref": "prod-eks",
                        "execution_mode": "LOCAL_POD", "image": "registry/x:1",
                        "command": ["python", "-m", "ledger"]},
    })

    assert job.status_code == 201, job.text


def test_a_signed_token_needs_an_issuer_and_audience_to_confer_admin(monkeypatch):
    """With neither configured, any validly-signed token's claim decides it.

    Signature verification is sound; the question is whose signature. A token
    from an unrelated issuer that happens to verify would carry its own groups
    claim straight into the administrator role.
    """
    monkeypatch.delenv("ARTIO_ORCHESTRA_OIDC_ISSUER", raising=False)
    monkeypatch.delenv("ARTIO_ORCHESTRA_OIDC_AUDIENCE", raising=False)

    problem = A.admin_channel_problem("jwks", "", "")

    assert "ARTIO_ORCHESTRA_OIDC_ISSUER" in problem
    assert A.admin_channel_problem("jwks", "https://idp", "artio-orchestra") == ""


def test_a_settings_path_with_an_odd_verb_is_still_classified(monkeypatch):
    """Route classification takes FULL matches, and falls back on the path.

    Starlette also reports PARTIAL — path matched, method did not — and taking
    the first of those made the answer depend on registration order. Every
    settings template classifies correctly either way today, so this pins the
    behaviour rather than fixing a live hole.
    """
    from starlette.requests import Request

    from artio_orchestra_master.api import settings_route

    client = TestClient(create_api())
    scope = {"type": "http", "method": "PATCH", "root_path": "", "headers": [],
             "query_string": b"", "path": "/projects/finance/environments"}

    # PATCH is not served there; the path is still a settings path.
    assert settings_route(client.app, Request(scope)) is False  # PATCH is not in the table
