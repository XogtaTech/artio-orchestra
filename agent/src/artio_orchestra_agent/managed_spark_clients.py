import json
from hashlib import sha256
from typing import Any, Mapping

from artio_orchestra_agent.drivers import DriverResult
from artio_orchestra_agent.governance import managed_handoff
from artio_orchestra_agent.provider_retry import SubmissionUnknown, call_with_retries, submit_once
from artio_orchestra_agent.remote_drivers import RemoteStatus


class DatabricksManagedClient:
    def __init__(self, client: Any, retry: Any = call_with_retries) -> None:
        self._jobs = getattr(client, "jobs", client)
        self._retry = retry

    def submit(
        self,
        target_ref: Mapping[str, str],
        identity_ref: str,
        extra_attributes: bytes,
        request_id: str = "",
    ) -> str:
        payload = _json_value(target_ref, "json", dict)
        governance = managed_handoff(extra_attributes)
        if governance is not None:
            parameters = payload.get("parameters", [])
            if not isinstance(parameters, list):
                raise ValueError("Databricks parameters must be an array")
            payload["parameters"] = [
                *parameters,
                "--artio-orchestra-governance-handoff",
                json.dumps(governance, separators=(",", ":"), sort_keys=True),
            ]
        if request_id:
            payload["idempotency_token"] = request_id
        response = self._retry(lambda: self._jobs.submit(**payload))
        response = getattr(response, "response", response)
        return _required_handle(response, "run_id", "Databricks")

    def poll_status(self, handle: str) -> RemoteStatus:
        run = self._retry(lambda: self._jobs.get_run(run_id=_numeric_handle(handle)))
        state = getattr(run, "state", None)
        lifecycle = _enum_value(getattr(state, "life_cycle_state", state))
        if lifecycle in {"PENDING", "QUEUED", "BLOCKED", "WAITING_FOR_RETRY"}:
            return RemoteStatus.PENDING
        if lifecycle in {"RUNNING", "TERMINATING"}:
            return RemoteStatus.RUNNING
        result = _enum_value(getattr(state, "result_state", None))
        if result == "SUCCESS":
            return RemoteStatus.SUCCEEDED
        if result in {"CANCELED", "CANCELLED"}:
            return RemoteStatus.CANCELLED
        return RemoteStatus.FAILED

    def fetch_result(self, handle: str) -> DriverResult:
        run = self._retry(lambda: self._jobs.get_run(run_id=_numeric_handle(handle)))
        state = getattr(run, "state", None)
        result = _enum_value(getattr(state, "result_state", None))
        succeeded = result == "SUCCESS"
        return DriverResult(
            exit_code=0 if succeeded else 1,
            outputs={"run_id": handle},
            error=None if succeeded else _state_message(state, "Databricks run failed"),
        )

    def cancel(self, handle: str) -> None:
        self._retry(lambda: self._jobs.cancel_run(run_id=_numeric_handle(handle)))


class EmrManagedClient:
    def __init__(self, client: Any, retry: Any = call_with_retries) -> None:
        self._client = client
        self._retry = retry

    def submit(
        self,
        target_ref: Mapping[str, str],
        identity_ref: str,
        extra_attributes: bytes,
        request_id: str = "",
    ) -> str:
        cluster_id = self._cluster_id(target_ref)
        steps = _json_value(target_ref, "steps", list)
        governance = managed_handoff(extra_attributes)
        if governance is not None:
            encoded = json.dumps(governance, separators=(",", ":"), sort_keys=True)
            prepared_steps = []
            for step in steps:
                jar_step = step.get("HadoopJarStep")
                if not isinstance(jar_step, dict):
                    raise ValueError(
                        "EMR governed steps require a HadoopJarStep object"
                    )
                arguments = jar_step.get("Args", [])
                if not isinstance(arguments, list):
                    raise ValueError("EMR HadoopJarStep.Args must be an array")
                prepared = dict(step)
                prepared["HadoopJarStep"] = {
                    **jar_step,
                    "Args": [
                        *arguments,
                        "--artio-orchestra-governance-handoff",
                        encoded,
                    ],
                }
                prepared_steps.append(prepared)
            steps = prepared_steps
        if request_id:
            marker = _emr_request_marker(request_id)
            steps = _marked_emr_steps(steps, marker)

        def add():
            # Before every attempt: one that ended with an error 500, or
            # without an answer, can have added the steps.
            existing = self._find_existing_steps(cluster_id, marker, len(steps)) if request_id else None
            return existing or self._added(
                cluster_id, self._client.add_job_flow_steps(JobFlowId=cluster_id, Steps=steps))

        return self._retry(add)

    #: A cluster lists its steps newest first, 50 at a time.
    MAX_SCAN_PAGES = 20

    @staticmethod
    def _added(cluster_id: str, response: Mapping[str, Any]) -> str:
        step_ids = [str(value) for value in response.get("StepIds", ()) if value]
        if not step_ids:
            raise RuntimeError("EMR returned no step identifiers")
        return json.dumps(
            {"cluster_id": cluster_id, "step_ids": step_ids},
            separators=(",", ":"),
            sort_keys=True,
        )

    def _find_existing_steps(self, cluster_id: str, marker: str, count: int):
        list_steps = getattr(self._client, "list_steps", None)
        if list_steps is None:
            return None
        matches, page = [], {}
        for _ in range(self.MAX_SCAN_PAGES):
            response = list_steps(ClusterId=cluster_id, **page)
            matches += [
                step for step in response.get("Steps", ())
                if str(step.get("Name", "")).startswith(marker)
            ]
            if len(matches) >= count or not response.get("Marker"):
                break
            page = {"Marker": response["Marker"]}
        if len(matches) != count:
            return None
        step_ids = [str(step.get("Id", "")) for step in matches]
        if any(not step_id for step_id in step_ids):
            return None
        return json.dumps(
            {"cluster_id": cluster_id, "step_ids": step_ids},
            separators=(",", ":"),
            sort_keys=True,
        )

    def poll_status(self, handle: str) -> RemoteStatus:
        states = [
            self._step_state(cluster_id, step_id)
            for cluster_id, step_id in self._steps(handle)
        ]
        if any(state not in {"COMPLETED", "FAILED", "INTERRUPTED", "CANCELLED"} for state in states):
            # After one that failed the cluster can go on with the next.
            return RemoteStatus.PENDING if all(state == "PENDING" for state in states) else RemoteStatus.RUNNING
        if any(state in {"FAILED", "INTERRUPTED"} for state in states):
            return RemoteStatus.FAILED
        if any(state == "CANCELLED" for state in states):
            return RemoteStatus.CANCELLED
        return RemoteStatus.SUCCEEDED

    def fetch_result(self, handle: str) -> DriverResult:
        steps = self._steps(handle)
        states = [self._step_state(cluster_id, step_id) for cluster_id, step_id in steps]
        succeeded = all(state == "COMPLETED" for state in states)
        return DriverResult(
            exit_code=0 if succeeded else 1,
            outputs={"cluster_id": steps[0][0], "step_ids": [item[1] for item in steps]},
            error=None if succeeded else "EMR steps ended in {}".format(", ".join(states)),
        )

    def cancel(self, handle: str) -> None:
        steps = self._steps(handle)
        self._retry(lambda: self._client.cancel_steps(
            ClusterId=steps[0][0],
            StepIds=[item[1] for item in steps],
        ))

    def _step_state(self, cluster_id: str, step_id: str) -> str:
        response = self._retry(lambda: self._client.describe_step(ClusterId=cluster_id, StepId=step_id))
        return str(response["Step"]["Status"]["State"]).upper()

    def _cluster_id(self, target_ref: Mapping[str, str]) -> str:
        cluster_id = target_ref.get("job_flow_id", "").strip()
        if cluster_id:
            return cluster_id
        cluster_name = target_ref.get("job_flow_name", "").strip()
        if not cluster_name:
            raise ValueError("target_ref requires job_flow_id or job_flow_name")
        response = self._retry(lambda: self._client.list_clusters(
            ClusterStates=["STARTING", "BOOTSTRAPPING", "RUNNING", "WAITING"]
        ))
        matches = [
            str(cluster["Id"])
            for cluster in response.get("Clusters", ())
            if cluster.get("Name") == cluster_name and cluster.get("Id")
        ]
        if len(matches) != 1:
            raise ValueError(
                "EMR job_flow_name must resolve to exactly one active cluster"
            )
        return matches[0]

    @staticmethod
    def _steps(handle: str):
        value = _handle_object(handle, "EMR")
        cluster_id = str(value.get("cluster_id", "")).strip()
        step_ids = value.get("step_ids")
        if not cluster_id or not isinstance(step_ids, list) or not step_ids:
            raise ValueError("invalid EMR execution handle")
        return tuple((cluster_id, str(step_id)) for step_id in step_ids)


class DataprocManagedClient:
    def __init__(self, client: Any, project_id: str = "", retry: Any = call_with_retries) -> None:
        self._retry = retry
        self._client = client
        self._project_id = project_id.strip()

    def submit(
        self,
        target_ref: Mapping[str, str],
        identity_ref: str,
        extra_attributes: bytes,
        request_id: str = "",
    ) -> str:
        project_id = target_ref.get("project_id", "").strip() or self._project_id
        if not project_id:
            raise ValueError(
                "Dataproc requires target_ref.project_id or a client project_id"
            )
        region = _require(target_ref, "region")
        job = _json_value(target_ref, "job", dict)
        governance = managed_handoff(extra_attributes)
        if governance is not None:
            encoded = json.dumps(governance, separators=(",", ":"), sort_keys=True)
            job_type = next(
                (
                    name
                    for name in (
                        "pyspark_job",
                        "pysparkJob",
                        "spark_job",
                        "sparkJob",
                        "hadoop_job",
                        "hadoopJob",
                        "spark_r_job",
                        "sparkRJob",
                    )
                    if isinstance(job.get(name), dict)
                ),
                None,
            )
            if job_type is None:
                raise ValueError("Dataproc governed job requires a supported job object")
            job_payload = dict(job[job_type])
            arguments = job_payload.get("args", [])
            if not isinstance(arguments, list):
                raise ValueError("Dataproc job args must be an array")
            job_payload["args"] = [
                *arguments,
                "--artio-orchestra-governance-handoff",
                encoded,
            ]
            job[job_type] = job_payload
        request = {"project_id": project_id, "region": region, "job": job}
        if request_id:
            request["request_id"] = request_id
        response = self._retry(lambda: self._client.submit_job(request=request))
        reference = getattr(response, "reference", None)
        job_id = getattr(reference, "job_id", None)
        if not job_id:
            raise RuntimeError("Dataproc returned no job identifier")
        return json.dumps(
            {"project_id": project_id, "region": region, "job_id": str(job_id)},
            separators=(",", ":"),
            sort_keys=True,
        )

    def poll_status(self, handle: str) -> RemoteStatus:
        state = self._job_state(handle)
        if state in {"PENDING", "SETUP_DONE"}:
            return RemoteStatus.PENDING
        # ATTEMPT_FAILURE: Dataproc itself starts a restartable job again.
        if state in {"RUNNING", "CANCEL_PENDING", "CANCEL_STARTED", "ATTEMPT_FAILURE"}:
            return RemoteStatus.RUNNING
        if state in {"", "STATE_UNSPECIFIED"}:
            raise RuntimeError("Dataproc returned no job state")
        if state == "DONE":
            return RemoteStatus.SUCCEEDED
        if state == "CANCELLED":
            return RemoteStatus.CANCELLED
        return RemoteStatus.FAILED

    def fetch_result(self, handle: str) -> DriverResult:
        state = self._job_state(handle)
        succeeded = state == "DONE"
        value = _handle_object(handle, "Dataproc")
        return DriverResult(
            exit_code=0 if succeeded else 1,
            outputs={"job_id": value["job_id"]},
            error=None if succeeded else "Dataproc job ended in {}".format(state),
        )

    def cancel(self, handle: str) -> None:
        self._retry(lambda: self._client.cancel_job(request=self._request(handle)))

    def _job_state(self, handle: str) -> str:
        job = self._retry(lambda: self._client.get_job(request=self._request(handle)))
        status = getattr(job, "status", None)
        return _enum_value(getattr(status, "state", status))

    @staticmethod
    def _request(handle: str):
        value = _handle_object(handle, "Dataproc")
        required = ("project_id", "region", "job_id")
        if any(not value.get(name) for name in required):
            raise ValueError("invalid Dataproc execution handle")
        return {name: value[name] for name in required}


class AzureSynapseManagedClient:
    def __init__(self, client: Any, retry: Any = call_with_retries) -> None:
        self._retry = retry
        self._client = getattr(client, "spark_batch", client)

    def submit(
        self,
        target_ref: Mapping[str, str],
        identity_ref: str,
        extra_attributes: bytes,
        request_id: str = "",
    ) -> str:
        spark_pool = _require(target_ref, "spark_pool")
        payload = _json_value(target_ref, "payload", dict)
        governance = managed_handoff(extra_attributes)
        if governance is not None:
            arguments = payload.get("args", [])
            if not isinstance(arguments, list):
                raise ValueError("Azure Synapse args must be an array")
            payload["args"] = [
                *arguments,
                "--artio-orchestra-governance-handoff",
                json.dumps(governance, separators=(",", ":"), sort_keys=True),
            ]
        request_id_field = target_ref.get("request_id_field", "").strip()
        if request_id and request_id_field:
            _set_request_id(payload, request_id_field, request_id)
        response = self._retry(
            lambda: submit_once(lambda: self._client.create_spark_batch_job(spark_pool, payload)))
        job_id = getattr(response, "id", None)
        if job_id is None:
            raise SubmissionUnknown("Azure Synapse returned no batch identifier")
        return json.dumps(
            {"spark_pool": spark_pool, "batch_id": str(job_id)},
            separators=(",", ":"),
            sort_keys=True,
        )

    def poll_status(self, handle: str) -> RemoteStatus:
        state = self._batch_state(handle)
        if state in {"NOT_STARTED", "STARTING"}:
            return RemoteStatus.PENDING
        if state in {"RUNNING", "BUSY", "SHUTTING_DOWN", "RECOVERING"}:
            return RemoteStatus.RUNNING
        if state in {"SUCCESS", "SUCCEEDED"}:
            return RemoteStatus.SUCCEEDED
        if state in {"KILLED", "CANCELLED"}:
            return RemoteStatus.CANCELLED
        return RemoteStatus.FAILED

    def fetch_result(self, handle: str) -> DriverResult:
        state = self._batch_state(handle)
        succeeded = state in {"SUCCESS", "SUCCEEDED"}
        value = _handle_object(handle, "Azure Synapse")
        return DriverResult(
            exit_code=0 if succeeded else 1,
            outputs={"batch_id": value["batch_id"]},
            error=None if succeeded else "Azure Synapse batch ended in {}".format(state),
        )

    def cancel(self, handle: str) -> None:
        value = self._handle(handle)
        self._retry(lambda: self._client.cancel_spark_batch_job(value["spark_pool"], value["batch_id"]))

    def _batch_state(self, handle: str) -> str:
        value = self._handle(handle)
        batch = self._retry(lambda: self._client.get_spark_batch_job(value["spark_pool"], value["batch_id"]))
        return _enum_value(getattr(batch, "state", None))

    @staticmethod
    def _handle(handle: str):
        value = _handle_object(handle, "Azure Synapse")
        if not value.get("spark_pool") or not value.get("batch_id"):
            raise ValueError("invalid Azure Synapse execution handle")
        return value


def _require(target_ref: Mapping[str, str], name: str) -> str:
    value = target_ref.get(name, "")
    if not isinstance(value, str) or not value.strip():
        raise ValueError("target_ref requires {}".format(name))
    return value.strip()


def _json_value(target_ref: Mapping[str, str], name: str, expected_type: type):
    raw = _require(target_ref, name)
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError("target_ref.{} must be valid JSON".format(name)) from error
    if not isinstance(value, expected_type) or not value:
        raise ValueError(
            "target_ref.{} must be a non-empty JSON {}".format(
                name, expected_type.__name__
            )
        )
    return value


def _emr_request_marker(request_id: str) -> str:
    return "artio-orchestra-{}-".format(sha256(request_id.encode("utf-8")).hexdigest()[:24])


def _marked_emr_steps(steps, marker: str):
    marked = []
    for index, step in enumerate(steps):
        if not isinstance(step, Mapping):
            raise ValueError("target_ref.steps must contain JSON objects")
        value = dict(step)
        value["Name"] = "{}{}".format(marker, index)
        marked.append(value)
    return marked


def _required_handle(response: Any, name: str, provider: str) -> str:
    value = getattr(response, name, None)
    if value is None and isinstance(response, Mapping):
        value = response.get(name)
    if value is None or not str(value).strip():
        raise RuntimeError("{} returned no execution identifier".format(provider))
    return str(value)


def _numeric_handle(handle: str):
    return int(handle) if handle.isdigit() else handle


def _handle_object(handle: str, provider: str):
    try:
        value = json.loads(handle)
    except json.JSONDecodeError as error:
        raise ValueError("invalid {} execution handle".format(provider)) from error
    if not isinstance(value, dict):
        raise ValueError("invalid {} execution handle".format(provider))
    return value


def _enum_value(value: Any) -> str:
    if value is None:
        return ""
    raw = getattr(value, "value", value)
    if isinstance(raw, int):
        raw = getattr(value, "name", raw)
    return str(raw).split(".")[-1].upper()


def _state_message(state: Any, fallback: str) -> str:
    message = getattr(state, "state_message", None)
    return str(message).strip() if message else fallback


def _set_request_id(payload: Mapping[str, Any], field: str, request_id: str) -> None:
    if not field or any(not part.strip() for part in field.split(".")):
        raise ValueError("target_ref.request_id_field must be a non-empty field path")
    target = payload
    parts = field.split(".")
    for part in parts[:-1]:
        value = target.get(part)
        if not isinstance(value, dict):
            raise ValueError("target_ref.request_id_field must address an object")
        target = value
    leaf = parts[-1]
    if leaf in target:
        raise ValueError("target_ref.request_id_field must not overwrite payload data")
    target[leaf] = request_id
