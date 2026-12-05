"""Hello-world job definitions and API-backed seeding.

These are real, runnable jobs, not fixtures: each command executes in the Child
agent and produces genuine stdout. Only runtimes that can complete without an
external artifact or cluster are included, so every seeded job can be run from
the console.

SPARK and JAR are deliberately absent. Their Artio Orchestra runtime images require a
submitted artifact (a jar, a Spark application) that a hello-world cannot
honestly supply, and a seeded job that always fails is worse than no job.
"""

from __future__ import annotations

import json
import urllib.error
import urllib.request
from typing import Any, Dict, List, Optional, Tuple

# A cron that will not fire on its own; seeded jobs are meant to be run manually
# from the console. February 30th never occurs.
NEVER_FIRES = "0 0 30 2 *"
DEMO_GROUP = "hello-extracts"
DEMO_SIGNAL = "finance.fx.published"

HELLO_WORLD_JOBS: List[Dict[str, Any]] = [
    {
        "job_id": "hello-python",
        "name": "Hello world (Python)",
        "runtime_type": "PYTHON",
        "image": "ghcr.io/xogtatech/artio-orchestra-python-runner:0.1.0",
        "command": ["python", "-c", "print('Hello world from the Artio Orchestra PYTHON runtime')"],
        "summary": "Runs a Python one-liner in the Child agent runtime.",
        # Extract-style jobs share a group so a downstream job can wait on all
        # of them with one condition.
        "group_id": DEMO_GROUP,
    },
    {
        "job_id": "hello-shell",
        "name": "Hello world (Shell)",
        "runtime_type": "SHELL",
        "image": "ghcr.io/xogtatech/artio-orchestra-python-runner:0.1.0",
        "command": ["sh", "-c", "echo 'Hello world from the Artio Orchestra SHELL runtime'"],
        "summary": "Runs a POSIX shell command in the Child agent runtime.",
        "group_id": DEMO_GROUP,
    },
    {
        "job_id": "hello-sql",
        "name": "Hello world (SQL)",
        "runtime_type": "SQL",
        "image": "ghcr.io/xogtatech/artio-orchestra-sql-runner:0.1.0",
        # The job's own database, inside the runner container, not Orchestra's
        # storage: an in-memory one lets the demo execute real SQL with no
        # server to provision on the Child.
        "command": [
            "python",
            "-c",
            "import sqlite3;print(sqlite3.connect(':memory:')"
            ".execute(\"select 'Hello world from the Artio Orchestra SQL runtime'\").fetchone()[0])",
        ],
        "summary": "Executes a real SQL statement against an in-memory database.",
        # Waits for every member of the extract group plus one named signal, so
        # the lineage view shows group expansion and a signal block together.
        "dependencies": [
            {"condition": "SUCCESS", "group_id": DEMO_GROUP, "cross_project": False, "exit_codes": []},
            {"condition": "SUCCESS", "named_token": DEMO_SIGNAL, "cross_project": False, "exit_codes": []},
        ],
    },
    {
        # Last, so the chain reads python+shell -> sql -> container and the
        # lineage view has two levels in each direction. Order matters: the API
        # rejects a dependency on a job that is not registered yet.
        "job_id": "hello-container",
        "name": "Hello world (Container)",
        "runtime_type": "CONTAINER",
        "image": "ghcr.io/xogtatech/artio-orchestra-python-runner:0.1.0",
        "command": ["sh", "-c", "echo 'Hello world from the Artio Orchestra CONTAINER runtime'"],
        "summary": "Runs a container entrypoint command; the image is used on the Kubernetes path.",
        "dependencies": [
            {"condition": "SUCCESS", "job_id": "hello-sql", "cross_project": False, "exit_codes": []},
        ],
    },
]


class DemoSeedError(RuntimeError):
    """Raised when the Master API rejects a seeded definition."""


def call(
    base_url: str,
    method: str,
    path: str,
    project_id: str,
    operator_id: str,
    body: Optional[Dict[str, Any]] = None,
    opener: Any = None,
    timeout: float = 15.0,
) -> Tuple[int, Any]:
    payload = None if body is None else json.dumps(body).encode("utf-8")
    request = urllib.request.Request(base_url.rstrip("/") + path, data=payload, method=method)
    request.add_header("X-Artio-Orchestra-Project-ID", project_id)
    request.add_header("X-Artio-Orchestra-Operator-ID", operator_id)
    if payload is not None:
        request.add_header("Content-Type", "application/json")
    send = opener or urllib.request.urlopen
    try:
        with send(request, timeout=timeout) as response:
            raw = response.read().decode("utf-8")
            return response.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as error:
        raw = error.read().decode("utf-8")
        try:
            return error.code, json.loads(raw)
        except ValueError:
            return error.code, raw


def job_payload(definition: Dict[str, Any], environment_ref: str) -> Dict[str, Any]:
    return {
        "job_id": definition["job_id"],
        "name": definition["name"],
        "job_type": "batch",
        "launch_spec": {
            "runtime_type": definition["runtime_type"],
            "target_environment_ref": environment_ref,
            "execution_mode": "LOCAL_POD",
            "image": definition["image"],
            "command": definition["command"],
        },
        "dependencies": [],
        "priority": 0,
        "retries": 0,
        "timeout_seconds": 120,
        "extra_attributes_base64": "",
        "enabled": True,
    }


def schedule_payload(
    tenant_id: str,
    child_airflow_ref: str,
    environment_name: str,
    definition: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    definition = definition or {}
    return {
        "tenant_id": tenant_id,
        "child_airflow_ref": child_airflow_ref,
        "environment_name": environment_name,
        "time_trigger": {"time_zone": "UTC", "cron": NEVER_FIRES, "run_times": []},
        "dependencies": list(definition.get("dependencies", [])),
        "dependency_logic": "ALL",
        "local_trigger_details": {},
        "actions": [],
        "misfire_policy": "SKIP",
        **({"group_id": definition["group_id"]} if definition.get("group_id") else {}),
    }


def _schedule_version(
    base_url: str, project_id: str, operator_id: str, job_id: str, opener: Any = None
) -> Optional[int]:
    status, body = call(
        base_url, "GET", "/projects/{}/schedules".format(project_id), project_id, operator_id, opener=opener
    )
    if status != 200 or not isinstance(body, list):
        return None
    for record in body:
        if record.get("job_id") == job_id:
            return record.get("version")
    return None


def seed(
    base_url: str,
    project_id: str,
    operator_id: str,
    environment_ref: str,
    tenant_id: str,
    child_airflow_ref: str,
    environment_name: str = "production",
    opener: Any = None,
) -> List[Dict[str, str]]:
    """Register every hello-world job and a manual-only schedule for it."""
    results: List[Dict[str, str]] = []
    for definition in HELLO_WORLD_JOBS:
        job_id = definition["job_id"]
        status, body = call(
            base_url,
            "POST",
            "/projects/{}/jobs".format(project_id),
            project_id,
            operator_id,
            job_payload(definition, environment_ref),
            opener=opener,
        )
        if status == 409:
            outcome = "already registered"
        elif status in (200, 201):
            outcome = "registered"
        else:
            raise DemoSeedError("{} rejected: {} {}".format(job_id, status, body))

        payload = schedule_payload(tenant_id, child_airflow_ref, environment_name, definition)
        status, body = call(
            base_url,
            "POST",
            "/projects/{}/jobs/{}/schedule".format(project_id, job_id),
            project_id,
            operator_id,
            payload,
            opener=opener,
        )
        if status == 409:
            # Re-seeding must converge an existing schedule, otherwise changed
            # groups or dependencies would be silently dropped.
            version = _schedule_version(base_url, project_id, operator_id, job_id, opener)
            if version is None:
                raise DemoSeedError("{} schedule conflicted but was not readable".format(job_id))
            status, body = call(
                base_url,
                "PUT",
                "/projects/{}/jobs/{}/schedule?expected_version={}".format(project_id, job_id, version),
                project_id,
                operator_id,
                payload,
                opener=opener,
            )
        if status not in (200, 201):
            raise DemoSeedError("{} schedule rejected: {} {}".format(job_id, status, body))
        results.append({"job_id": job_id, "runtime_type": definition["runtime_type"], "status": outcome})
    return results
