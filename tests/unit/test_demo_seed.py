import json
from typing import Any, Dict, List

import pytest

from artio_orchestra_cli.demo import (
    HELLO_WORLD_JOBS,
    DemoSeedError,
    job_payload,
    schedule_payload,
    seed,
)


class Response:
    def __init__(self, status: int, body: Any) -> None:
        self.status = status
        self._body = json.dumps(body).encode("utf-8")

    def read(self) -> bytes:
        return self._body

    def __enter__(self) -> "Response":
        return self

    def __exit__(self, *args: Any) -> bool:
        return False


class Recorder:
    """Stands in for the Master API.

    `job_status` and `schedule_status` are applied to the job and schedule
    creation endpoints respectively, mirroring how the real API distinguishes
    them. GET /schedules returns a listing so conflict recovery can read a
    version, as it does against a live Master.
    """

    def __init__(self, job_status: int = 201, schedule_status: int = 201) -> None:
        self.calls: List[Dict[str, Any]] = []
        self._job_status = job_status
        self._schedule_status = schedule_status

    def __call__(self, request, timeout=None) -> Response:
        body = request.data.decode("utf-8") if request.data else None
        url = request.full_url
        self.calls.append({
            "method": request.get_method(),
            "url": url,
            "headers": {key.lower(): value for key, value in request.header_items()},
            "body": json.loads(body) if body else None,
        })
        if request.get_method() == "GET" and url.endswith("/schedules"):
            return Response(200, [
                {"job_id": definition["job_id"], "version": 4} for definition in HELLO_WORLD_JOBS
            ])
        if request.get_method() == "PUT":
            # A conflicting create is followed by an update, which succeeds.
            return Response(200, {"ok": True})
        if url.endswith("/jobs"):
            return Response(self._job_status, {"detail": "conflict"})
        if url.endswith("/schedule"):
            return Response(self._schedule_status, {"detail": "conflict"})
        return Response(201, {"ok": True})


def test_every_seeded_job_is_locally_runnable() -> None:
    # Runtimes needing a submitted artifact or a cluster cannot produce an honest
    # hello world, so they must stay out of the seed set.
    runtimes = {definition["runtime_type"] for definition in HELLO_WORLD_JOBS}
    assert runtimes == {"PYTHON", "SHELL", "CONTAINER", "SQL"}
    assert "SPARK" not in runtimes and "JAR" not in runtimes
    for definition in HELLO_WORLD_JOBS:
        assert definition["command"], "a hello world must actually execute something"
        assert definition["command"][0] in {"python", "sh"}


def test_job_payload_targets_the_requested_environment() -> None:
    payload = job_payload(HELLO_WORLD_JOBS[0], "finance-k8s")

    assert payload["launch_spec"]["target_environment_ref"] == "finance-k8s"
    assert payload["launch_spec"]["execution_mode"] == "LOCAL_POD"
    assert payload["enabled"] is True
    assert payload["extra_attributes_base64"] == ""


def test_seed_forms_a_two_level_lineage_chain() -> None:
    by_id = {definition["job_id"]: definition for definition in HELLO_WORLD_JOBS}
    order = [definition["job_id"] for definition in HELLO_WORLD_JOBS]

    # python + shell share a group; sql waits on that group and a signal;
    # container waits on sql. That gives two levels in each direction.
    assert by_id["hello-python"]["group_id"] == by_id["hello-shell"]["group_id"]
    sql_targets = {
        item.get("group_id") or item.get("named_token")
        for item in by_id["hello-sql"]["dependencies"]
    }
    assert sql_targets == {by_id["hello-python"]["group_id"], "finance.fx.published"}
    assert by_id["hello-container"]["dependencies"][0]["job_id"] == "hello-sql"

    # A dependency target must already be registered when its schedule is sent.
    assert order.index("hello-sql") < order.index("hello-container")


def test_schedule_payload_carries_group_and_dependencies() -> None:
    definition = {"group_id": "hello-extracts", "dependencies": [{"condition": "SUCCESS", "job_id": "x"}]}

    payload = schedule_payload("xogta", "finance-child", "production", definition)

    assert payload["group_id"] == "hello-extracts"
    assert payload["dependencies"] == definition["dependencies"]


def test_seeded_schedules_never_fire_on_their_own() -> None:
    payload = schedule_payload("xogta", "finance-child", "production")

    # February 30th never occurs, so the schedule is manual-only.
    assert payload["time_trigger"]["cron"] == "0 0 30 2 *"
    assert payload["misfire_policy"] == "SKIP"
    assert payload["dependencies"] == []


def test_seed_registers_a_job_and_schedule_for_each_definition() -> None:
    recorder = Recorder()

    report = seed(
        "http://master.example",
        "finance",
        "operator@example.com",
        "finance-k8s",
        "xogta",
        "finance-child",
        opener=recorder,
    )

    assert [item["job_id"] for item in report] == [d["job_id"] for d in HELLO_WORLD_JOBS]
    assert all(item["status"] == "registered" for item in report)
    assert len(recorder.calls) == len(HELLO_WORLD_JOBS) * 2
    job_calls = [call for call in recorder.calls if call["url"].endswith("/jobs")]
    assert len(job_calls) == len(HELLO_WORLD_JOBS)
    for call in recorder.calls:
        assert call["headers"]["x-artio-orchestra-project-id"] == "finance"
        assert call["headers"]["x-artio-orchestra-operator-id"] == "operator@example.com"


def test_seed_reports_existing_jobs_without_failing() -> None:
    recorder = Recorder(job_status=409)

    report = seed(
        "http://master.example",
        "finance",
        "operator@example.com",
        "finance-k8s",
        "xogta",
        "finance-child",
        opener=recorder,
    )

    assert all(item["status"] == "already registered" for item in report)


def test_seed_raises_when_the_api_rejects_a_definition() -> None:
    recorder = Recorder(job_status=422)

    with pytest.raises(DemoSeedError) as failure:
        seed(
            "http://master.example",
            "finance",
            "operator@example.com",
            "finance-k8s",
            "xogta",
            "finance-child",
            opener=recorder,
        )

    assert "hello-python" in str(failure.value)


def test_seed_converges_an_existing_schedule_instead_of_skipping_it() -> None:
    # Re-seeding with changed groups or dependencies must update the schedule,
    # not silently leave the previous definition in place.
    recorder = Recorder(schedule_status=409)

    seed(
        "http://master.example",
        "finance",
        "operator@example.com",
        "finance-k8s",
        "xogta",
        "finance-child",
        opener=recorder,
    )

    updates = [call for call in recorder.calls if call["method"] == "PUT"]
    assert len(updates) == len(HELLO_WORLD_JOBS)
    assert all("expected_version=4" in call["url"] for call in updates)
    container = next(call for call in updates if "hello-container" in call["url"])
    assert container["body"]["dependencies"][0]["job_id"] == "hello-sql"
