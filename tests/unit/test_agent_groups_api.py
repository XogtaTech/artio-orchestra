"""Agent groups: which Agents share a scheduling unit, set by an administrator."""

from fastapi.testclient import TestClient

from artio_orchestra_master.api import SETTINGS_ROUTES, create_api


ADMIN_ROLE = "artio-orchestra-admins"
COLLECTION = "/projects/finance/agent-groups"


def headers(*, admin=True, project="finance"):
    values = {"X-Artio-Orchestra-Project-ID": project, "X-Artio-Orchestra-Operator-ID": "rajesh"}
    if admin:
        values["X-Artio-Orchestra-Operator-Roles"] = ADMIN_ROLE
    return values


def group(group_id="small-sites", agents=("branch-a", "branch-b")):
    return {"group_id": group_id, "agents": list(agents)}


def test_agent_group_crud_with_optimistic_versioning() -> None:
    client = TestClient(create_api())
    item = COLLECTION + "/small-sites"

    created = client.post(COLLECTION, headers=headers(), json=group())
    assert created.status_code == 201, created.text
    assert created.json() == {
        "group_id": "small-sites", "agents": ["branch-a", "branch-b"],
        "project_id": "finance", "version": 1,
    }
    assert client.get(COLLECTION, headers=headers()).json() == [created.json()]
    assert client.get(item, headers=headers()).json() == created.json()

    updated = client.put(item + "?expected_version=1", headers=headers(), json=group(agents=("branch-c",)))
    assert updated.status_code == 200
    assert updated.json()["agents"] == ["branch-c"]
    assert updated.json()["version"] == 2

    stale = client.put(item + "?expected_version=1", headers=headers(), json=group())
    assert stale.status_code == 409
    assert stale.json()["detail"] == "agent group version conflict"

    assert client.delete(item + "?expected_version=1", headers=headers()).status_code == 409
    assert client.delete(item + "?expected_version=2", headers=headers()).status_code == 204
    assert client.get(item, headers=headers()).status_code == 404
    assert client.get(COLLECTION, headers=headers()).json() == []


def test_changing_agent_groups_requires_the_administrator_role() -> None:
    client = TestClient(create_api())
    item = COLLECTION + "/small-sites"

    assert client.post(COLLECTION, headers=headers(admin=False), json=group()).status_code == 403
    assert client.post(COLLECTION, headers=headers(), json=group()).status_code == 201
    assert client.put(item + "?expected_version=1", headers=headers(admin=False), json=group()).status_code == 403
    assert client.delete(item + "?expected_version=1", headers=headers(admin=False)).status_code == 403
    # Reading them is not a setting: an operator may see which unit an Agent is in.
    assert client.get(COLLECTION, headers=headers(admin=False)).status_code == 200
    assert {
        ("POST", "/projects/{project_id}/agent-groups"),
        ("PUT", "/projects/{project_id}/agent-groups/{group_id}"),
        ("DELETE", "/projects/{project_id}/agent-groups/{group_id}"),
    } <= SETTINGS_ROUTES


def test_an_agent_cannot_be_in_two_groups_even_across_projects() -> None:
    client = TestClient(create_api())
    assert client.post(COLLECTION, headers=headers(), json=group()).status_code == 201

    same_project = client.post(COLLECTION, headers=headers(), json=group("other", ("branch-b",)))
    other_project = client.post(
        "/projects/risk/agent-groups", headers=headers(project="risk"), json=group("risk-sites", ("branch-a",)),
    )
    second_with_existing_id = client.post(COLLECTION, headers=headers(), json=group(agents=("branch-z",)))

    assert same_project.status_code == 409
    assert same_project.json()["detail"] == "agent branch-b already belongs to an agent group"
    # The group holding it belongs to another project, so it is not named.
    assert other_project.status_code == 409
    assert "small-sites" not in other_project.json()["detail"]
    assert second_with_existing_id.status_code == 409

    moved = client.put(
        COLLECTION + "/small-sites?expected_version=1", headers=headers(), json=group(agents=("branch-a",)),
    )
    assert moved.status_code == 200
    assert client.post(COLLECTION, headers=headers(), json=group("other", ("branch-b",))).status_code == 201


def test_agent_group_payloads_are_validated() -> None:
    client = TestClient(create_api())

    assert client.post(COLLECTION, headers=headers(), json=group(agents=())).status_code == 422
    assert client.post(COLLECTION, headers=headers(), json={"group_id": "", "agents": ["a"]}).status_code == 422
    duplicate = client.post(COLLECTION, headers=headers(), json=group(agents=("a", "a")))
    assert duplicate.status_code == 422
    assert "once" in duplicate.json()["detail"]
    assert client.post(COLLECTION, headers=headers(), json=group(agents=(" ",))).status_code == 422

    client.post(COLLECTION, headers=headers(), json=group())
    mismatch = client.put(COLLECTION + "/small-sites?expected_version=1", headers=headers(), json=group("renamed"))
    assert mismatch.status_code == 400
    missing = client.put(COLLECTION + "/nope?expected_version=1", headers=headers(), json=group("nope"))
    assert missing.status_code == 404
    assert client.put(COLLECTION + "/small-sites", headers=headers(), json=group()).status_code == 422


def test_agent_groups_are_confined_to_their_project() -> None:
    client = TestClient(create_api())
    client.post(COLLECTION, headers=headers(), json=group())

    assert client.get("/projects/risk/agent-groups", headers=headers(project="risk")).json() == []
    assert client.get("/projects/risk/agent-groups/small-sites", headers=headers(project="risk")).status_code == 404
    assert client.get(COLLECTION, headers=headers(project="risk")).status_code == 403
    assert client.delete(
        "/projects/risk/agent-groups/small-sites?expected_version=1", headers=headers(project="risk"),
    ).status_code == 404
