"""Assert one broker-backed orchestration path against an installed Master API.

The kind smoke installs Kafka, PostgreSQL, the Master control plane, and a Child
agent, then runs this script against a port-forwarded Master API. It authors a
Target Environment, a job, and a schedule, requests a manual run, and waits for
the terminal outcome to appear in the API projection the console reads.

Every hop is real: the Master resolves and publishes to
``artio-orchestra.<tenant>.<project>.work.dispatch`` over SCRAM/TLS, the Child agent
consumes it, executes the plan, and publishes to ``artio-orchestra.<tenant>.outcomes``,
which the Master outcome consumer projects back into run state.
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import time
import urllib.error
import urllib.request
from typing import Any, Dict, Optional, Tuple

ENVIRONMENT_ID = "finance-k8s"
JOB_ID = "artio-orchestra-smoke"
AGENT_ID = "finance-agent-a"
TERMINAL_STATUSES = {"SUCCESS", "FAILED", "SKIPPED", "CANCELLED", "COMMITTED_PENDING"}


class SmokeFailure(RuntimeError):
    """Raised when the installed system does not reach the expected state."""


def request(
    base_url: str,
    method: str,
    path: str,
    project_id: str,
    operator_id: str,
    body: Optional[Dict[str, Any]] = None,
    timeout: float = 15.0,
) -> Tuple[int, Any]:
    payload = None if body is None else json.dumps(body).encode("utf-8")
    call = urllib.request.Request(base_url.rstrip("/") + path, data=payload, method=method)
    call.add_header("X-Artio-Orchestra-Project-ID", project_id)
    call.add_header("X-Artio-Orchestra-Operator-ID", operator_id)
    # The smoke Master names smoke-admin as its administrator role
    # (deploy/smoke/kind/master-values.yaml); settings changes need it.
    call.add_header("X-Artio-Orchestra-Operator-Roles", "smoke-admin")
    if payload is not None:
        call.add_header("Content-Type", "application/json")
    try:
        # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- CI smoke harness: requests go to the smoke cluster base URL it was given
        with urllib.request.urlopen(call, timeout=timeout) as response:  # nosec B310 -- CI smoke harness: the smoke cluster base URL
            raw = response.read().decode("utf-8")
            return response.status, (json.loads(raw) if raw else None)
    except urllib.error.HTTPError as error:
        raw = error.read().decode("utf-8")
        try:
            return error.code, json.loads(raw)
        except ValueError:
            return error.code, raw


def wait_for_ready(base_url: str, deadline: float) -> None:
    last: Any = "no response"
    while time.time() < deadline:
        try:
            # nosemgrep: python.lang.security.audit.dynamic-urllib-use-detected.dynamic-urllib-use-detected -- CI smoke harness: requests go to the smoke cluster base URL it was given
            with urllib.request.urlopen(base_url.rstrip("/") + "/health/ready", timeout=5) as response:  # nosec B310 -- CI smoke harness: the smoke cluster base URL
                if response.status == 200:
                    return
        except Exception as error:  # noqa: BLE001 - any transport failure is a retry
            last = error
        time.sleep(2)
    raise SmokeFailure("Master API never became ready: {}".format(last))


def author(base_url: str, project_id: str, operator_id: str) -> None:
    """Create the environment, job, and schedule, converging an existing cluster."""
    environment = {
        "environment_id": ENVIRONMENT_ID,
        "name": "Finance smoke cluster",
        "kind": "K8S_CLUSTER",
        "region": "kind-local",
        # Must name a registered provider scheme; the reference IRSA provider
        # mints a handle without calling a cloud API.
        "runtime_identity_ref": "irsa:artio-orchestra-smoke",
        "serving_agents": [AGENT_ID],
        "endpoints": {},
    }
    status, body = request(
        base_url,
        "POST",
        "/projects/{}/environments".format(project_id),
        project_id,
        operator_id,
        environment,
    )
    if status == 409:
        # A kept cluster may hold an older definition; converge it rather than
        # asserting against whatever a previous run happened to register.
        status, current = request(
            base_url, "GET", "/projects/{}/environments".format(project_id), project_id, operator_id
        )
        version = None
        if status == 200 and isinstance(current, list):
            for record in current:
                if record.get("environment_id") == ENVIRONMENT_ID:
                    version = record.get("version")
        if version is None:
            raise SmokeFailure("environment {} conflicted but was not readable".format(ENVIRONMENT_ID))
        status, body = request(
            base_url,
            "PUT",
            "/projects/{}/environments/{}?expected_version={}".format(project_id, ENVIRONMENT_ID, version),
            project_id,
            operator_id,
            environment,
        )
    if status not in (200, 201):
        raise SmokeFailure("environment registration failed: {} {}".format(status, body))

    status, body = request(
        base_url,
        "POST",
        "/projects/{}/jobs".format(project_id),
        project_id,
        operator_id,
        {
            "job_id": JOB_ID,
            "name": "Artio Orchestra smoke",
            "job_type": "batch",
            "launch_spec": {
                "runtime_type": "PYTHON",
                "target_environment_ref": ENVIRONMENT_ID,
                "execution_mode": "LOCAL_POD",
                "image": "artio-orchestra-agent:smoke",
                "command": ["python", "-c", "print('artio-orchestra smoke ok')"],
            },
            "dependencies": [],
            "priority": 0,
            "retries": 0,
            "timeout_seconds": 120,
            "extra_attributes_base64": "",
            "enabled": True,
        },
    )
    if status not in (200, 201, 409):
        raise SmokeFailure("job registration failed: {} {}".format(status, body))

    status, body = request(
        base_url,
        "POST",
        "/projects/{}/jobs/{}/schedule".format(project_id, JOB_ID),
        project_id,
        operator_id,
        {
            "tenant_id": "xogta",
            "child_airflow_ref": "finance-child",
            "environment_name": "production",
            # A far-future cron keeps the scheduler from firing on its own; the
            # smoke asserts an explicit operator-requested run.
            "time_trigger": {"time_zone": "UTC", "cron": "0 0 1 1 *", "run_times": []},
            "dependencies": [],
            "dependency_logic": "ALL",
            "local_trigger_details": {},
            "actions": [],
            "misfire_policy": "SKIP",
        },
    )
    if status not in (200, 201, 409):
        raise SmokeFailure("schedule registration failed: {} {}".format(status, body))


def request_run(base_url: str, project_id: str, operator_id: str) -> str:
    status, body = request(
        base_url,
        "POST",
        "/projects/{}/jobs/{}/runs".format(project_id, JOB_ID),
        project_id,
        operator_id,
    )
    if status != 202 or not isinstance(body, dict):
        raise SmokeFailure("run request rejected: {} {}".format(status, body))
    return str(body.get("request_id"))


def await_dispatch(
    base_url: str,
    project_id: str,
    operator_id: str,
    request_id: str,
    deadline: float,
    on_dispatch=None,
) -> str:
    """Return the dispatch message ID, which outcomes carry as their correlation ID."""
    last: Any = None
    while time.time() < deadline:
        status, body = request(
            base_url, "GET", "/projects/{}/run-requests?limit=100".format(project_id), project_id, operator_id
        )
        if status == 200 and isinstance(body, list):
            for record in body:
                if record.get("request_id") != request_id:
                    continue
                last = record
                if record.get("status") == "DISPATCHED":
                    # The Agent reports outcomes correlated to the dispatch
                    # message ID; the request's own correlation_id identifies
                    # the scheduling decision, not the run.
                    message_id = str(record.get("message_id"))
                    if not message_id or message_id == "None":
                        raise SmokeFailure("dispatched request carried no message ID")
                    if on_dispatch is not None:
                        on_dispatch(message_id)
                    return message_id
                if record.get("status") in {"REJECTED", "CANCELLED"}:
                    raise SmokeFailure("run request terminated as {}".format(record.get("status")))
        time.sleep(2)
    raise SmokeFailure("scheduler never dispatched the run request; last state: {}".format(last))


def await_outcome(
    base_url: str, project_id: str, operator_id: str, correlation_id: str, deadline: float
) -> Dict[str, Any]:
    """Wait for the run this smoke dispatched, never an earlier one."""
    last: Any = None
    while time.time() < deadline:
        status, body = request(
            base_url, "GET", "/projects/{}/jobs/{}/runs?limit=50".format(project_id, JOB_ID), project_id, operator_id
        )
        if status == 200 and isinstance(body, list):
            for run in body:
                if run.get("correlation_id") != correlation_id:
                    continue
                last = run
                if run.get("status") in TERMINAL_STATUSES:
                    return run
        time.sleep(2)
    raise SmokeFailure("no terminal outcome was projected for {}; last run state: {}".format(correlation_id, last))


def await_child_health(base_url: str, project_id: str, operator_id: str, deadline: float) -> Dict[str, Any]:
    last: Any = None
    while time.time() < deadline:
        status, body = request(
            base_url, "GET", "/projects/{}/child-airflows/health".format(project_id), project_id, operator_id
        )
        if status == 200 and isinstance(body, dict):
            last = body
            if body.get("healthy", 0) >= 1:
                return body
        time.sleep(2)
    raise SmokeFailure("no Child reported a healthy heartbeat; last summary: {}".format(last))


def main() -> int:
    parser = argparse.ArgumentParser(description="Assert the installed Artio Orchestra orchestration path")
    parser.add_argument("--base-url", default="http://127.0.0.1:18080")
    parser.add_argument("--project", default="finance")
    parser.add_argument("--operator", default="smoke@xogtatech.example")
    parser.add_argument("--timeout", type=float, default=300.0)
    parser.add_argument(
        "--transport",
        choices=("kafka", "postgres"),
        default="kafka",
        help="Which transport the installed system runs (affects wording only)",
    )
    parser.add_argument(
        "--message-id-file",
        default=None,
        help="Write the dispatched message ID here for post-run shell assertions",
    )
    arguments = parser.parse_args()
    deadline = time.time() + arguments.timeout

    def on_dispatch(message_id: str) -> None:
        if arguments.message_id_file:
            with open(arguments.message_id_file, "w", encoding="utf-8") as handle:
                handle.write(message_id)
        hook = os.environ.get("ARTIO_ORCHESTRA_SMOKE_KILL_HOOK", "").strip()
        if hook:
            # Failover drill: the shell-provided command kills one agent
            # replica the moment the dispatch is observed.
            subprocess.run(["sh", "-c", hook], check=False)

    wait_for_ready(arguments.base_url, deadline)
    print("master API ready")

    author(arguments.base_url, arguments.project, arguments.operator)
    print("authored environment, job, and schedule")

    # The health projection enumerates the Child refs named by registered
    # schedules, so it can only report a heartbeat after authoring.
    health = await_child_health(arguments.base_url, arguments.project, arguments.operator, deadline)
    print("child heartbeat healthy: {}".format(json.dumps(health.get("children", []))))

    request_id = request_run(arguments.base_url, arguments.project, arguments.operator)
    print("requested run {}".format(request_id))

    correlation_id = await_dispatch(
        arguments.base_url, arguments.project, arguments.operator, request_id, deadline,
        on_dispatch=on_dispatch,
    )
    print("master dispatched run {} onto the {} transport as {}".format(
        request_id, arguments.transport, correlation_id
    ))

    run = await_outcome(
        arguments.base_url, arguments.project, arguments.operator, correlation_id, deadline
    )
    print("outcome projected: {}".format(json.dumps(run)))

    if run.get("status") != "SUCCESS":
        raise SmokeFailure("run finished as {}: {}".format(run.get("status"), run.get("error")))
    if run.get("exit_code") not in (0, None):
        raise SmokeFailure("run reported exit code {}".format(run.get("exit_code")))
    print("kind smoke assertion passed: define -> dispatch -> {} -> Child -> outcome".format(
        arguments.transport.upper()
    ))
    return 0


if __name__ == "__main__":
    try:
        sys.exit(main())
    except SmokeFailure as failure:
        print("smoke assertion failed: {}".format(failure), file=sys.stderr)
        sys.exit(1)
