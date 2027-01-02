import json
from hashlib import sha256
from typing import Any, Dict, Mapping, Optional

from artio_orchestra_agent.drivers import DriverResult
from artio_orchestra_agent.governance import managed_handoff
from artio_orchestra_agent.managed_results import store_result
from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
from artio_orchestra_agent.provider_retry import SubmissionUnknown, submit_once
from artio_orchestra_agent.remote_drivers import RemoteStatus


class CloudFunctionManagedClient:
    def __init__(
        self,
        client: Any,
        project_id: str = "",
        result_store: Optional[PostgresManagedResultStore] = None,
    ) -> None:
        self._client = client
        self._project_id = project_id.strip()
        self._results: Dict[str, DriverResult] = {}
        self._result_store = result_store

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
                "Cloud Functions requires target_ref.project_id or a client project_id"
            )
        project_id = _resource_segment(project_id, "project_id")
        location = _resource_segment(_require(target_ref, "location"), "location")
        function_id = _resource_segment(
            _require(target_ref, "function_id"), "function_id"
        )
        input_data = target_ref.get("input_data", "{}")
        if not isinstance(input_data, str):
            raise ValueError("target_ref.input_data must be a string")
        governance = managed_handoff(extra_attributes)
        if governance is not None:
            input_data = _inject_object(input_data, "artio_orchestra_governance_handoff", governance)
        request_id_field = target_ref.get("request_id_field", "").strip()
        if request_id and request_id_field:
            input_data = _inject_request_id(input_data, request_id_field, request_id)
        name = "projects/{}/locations/{}/functions/{}".format(
            project_id, location, function_id
        )
        response = submit_once(lambda: self._client.call_function(
            request={"name": name, "data": input_data}
        ))
        execution_id = str(getattr(response, "execution_id", "")).strip()
        if not execution_id:
            raise SubmissionUnknown("Cloud Functions returned no execution identifier")
        handle = json.dumps(
            {
                "project_id": project_id,
                "location": location,
                "function_id": function_id,
                "execution_id": execution_id,
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        error = str(getattr(response, "error", "") or "").strip()
        result = DriverResult(
            exit_code=1 if error else 0,
            outputs={
                "function_id": function_id,
                "execution_id": execution_id,
                "result": str(getattr(response, "result", "") or ""),
            },
            error=error or None,
        )
        self._results[handle] = result
        store_result(self._result_store, handle, result)
        return handle

    def poll_status(self, handle: str) -> RemoteStatus:
        result = self._result(handle)
        return RemoteStatus.SUCCEEDED if result.exit_code == 0 else RemoteStatus.FAILED

    def fetch_result(self, handle: str) -> DriverResult:
        # The stored copy stays until the execution is over; see the Lambda client.
        result = self._result(handle)
        self._results.pop(handle, None)
        return result

    def cancel(self, handle: str) -> None:
        _cloud_function_handle(handle)
        self._results.pop(handle, None)

    def _result(self, handle: str) -> DriverResult:
        _cloud_function_handle(handle)
        result = self._results.get(handle)
        if result is None and self._result_store is not None:
            result = self._result_store.peek(handle)
        if result is None:
            raise ValueError("unknown Cloud Functions execution handle")
        return result


class DataflowManagedClient:
    def __init__(
        self,
        flex_templates_client: Any,
        jobs_client: Any,
        project_id: str = "",
    ) -> None:
        self._flex_templates = flex_templates_client
        self._jobs = jobs_client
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
                "Dataflow requires target_ref.project_id or a client project_id"
            )
        location = _require(target_ref, "location")
        body = _json_object(target_ref, "body")
        launch_parameter = body.get("launchParameter", body.get("launch_parameter"))
        if not isinstance(launch_parameter, Mapping) or not launch_parameter:
            raise ValueError(
                "target_ref.body requires a non-empty launchParameter object"
            )
        launch_parameter = dict(launch_parameter)
        governance = managed_handoff(extra_attributes)
        if governance is not None:
            parameters = dict(launch_parameter.get("parameters") or {})
            parameters["artio_orchestra_governance_handoff"] = json.dumps(
                governance, separators=(",", ":"), sort_keys=True
            )
            launch_parameter["parameters"] = parameters
        if request_id:
            launch_parameter["jobName"] = _dataflow_request_name(request_id)
            existing = self._find_existing_job(project_id, location, launch_parameter["jobName"])
            if existing is not None:
                return existing
        response = self._flex_templates.launch_flex_template(
            request={
                "project_id": project_id,
                "location": location,
                "launch_parameter": _launch_parameter(launch_parameter),
            }
        )
        job = getattr(response, "job", None)
        job_id = getattr(job, "id", None)
        if not job_id:
            raise RuntimeError("Dataflow returned no job identifier")
        return json.dumps(
            {
                "project_id": project_id,
                "location": location,
                "job_id": str(job_id),
            },
            separators=(",", ":"),
            sort_keys=True,
        )

    def _find_existing_job(self, project_id: str, location: str, job_name: str):
        list_jobs = getattr(self._jobs, "list_jobs", None)
        if list_jobs is None:
            return None
        response = list_jobs(
            request={
                "project_id": project_id,
                "location": location,
                "filter": "ALL",
            }
        )
        for job in getattr(response, "jobs", []) or []:
            if getattr(job, "name", "") == job_name:
                job_id = str(getattr(job, "id", "")).strip()
                if job_id:
                    return json.dumps(
                        {
                            "project_id": project_id,
                            "location": location,
                            "job_id": job_id,
                        },
                        separators=(",", ":"),
                        sort_keys=True,
                    )
        return None

    def poll_status(self, handle: str) -> RemoteStatus:
        state = self._job_state(handle)
        if state in {"UNKNOWN", "STOPPED", "PENDING", "QUEUED"}:
            return RemoteStatus.PENDING
        if state in {
            "RUNNING",
            "DRAINING",
            "CANCELLING",
            "RESOURCE_CLEANING_UP",
        }:
            return RemoteStatus.RUNNING
        if state in {"DONE", "DRAINED"}:
            return RemoteStatus.SUCCEEDED
        if state == "CANCELLED":
            return RemoteStatus.CANCELLED
        return RemoteStatus.FAILED

    def fetch_result(self, handle: str) -> DriverResult:
        state = self._job_state(handle)
        value = _dataflow_handle(handle)
        succeeded = state in {"DONE", "DRAINED"}
        return DriverResult(
            exit_code=0 if succeeded else 1,
            outputs={"job_id": value["job_id"]},
            error=None if succeeded else "Dataflow job ended in {}".format(state),
        )

    def cancel(self, handle: str) -> None:
        value = _dataflow_handle(handle)
        self._jobs.update_job(
            request={
                "project_id": value["project_id"],
                "location": value["location"],
                "job_id": value["job_id"],
                "job": {"requested_state": "JOB_STATE_CANCELLED"},
            }
        )

    def _job_state(self, handle: str) -> str:
        value = _dataflow_handle(handle)
        job = self._jobs.get_job(
            request={
                "project_id": value["project_id"],
                "location": value["location"],
                "job_id": value["job_id"],
            }
        )
        return _state_name(getattr(job, "current_state", None))


def _require(target_ref: Mapping[str, str], name: str) -> str:
    value = target_ref.get(name, "")
    if not isinstance(value, str) or not value.strip():
        raise ValueError("target_ref requires {}".format(name))
    return value.strip()


def _resource_segment(value: str, name: str) -> str:
    if "/" in value:
        raise ValueError("target_ref.{} must be a resource segment".format(name))
    return value


def _json_object(target_ref: Mapping[str, str], name: str):
    raw = _require(target_ref, name)
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError("target_ref.{} must be valid JSON".format(name)) from error
    if not isinstance(value, dict):
        raise ValueError("target_ref.{} must be a JSON object".format(name))
    return value


def _dataflow_handle(handle: str):
    try:
        value = json.loads(handle)
    except json.JSONDecodeError as error:
        raise ValueError("invalid Dataflow execution handle") from error
    required = ("project_id", "location", "job_id")
    if not isinstance(value, dict) or any(not value.get(name) for name in required):
        raise ValueError("invalid Dataflow execution handle")
    return value


def _cloud_function_handle(handle: str):
    try:
        value = json.loads(handle)
    except json.JSONDecodeError as error:
        raise ValueError("invalid Cloud Functions execution handle") from error
    required = ("project_id", "location", "function_id", "execution_id")
    if not isinstance(value, dict) or any(not value.get(name) for name in required):
        raise ValueError("invalid Cloud Functions execution handle")
    return value


def _launch_parameter(value: Mapping[str, Any]):
    result = {}
    field_names = {
        "jobName": "job_name",
        "containerSpecGcsPath": "container_spec_gcs_path",
        "launchOptions": "launch_options",
        "transformNameMappings": "transform_name_mappings",
    }
    for name, item in value.items():
        normalized = field_names.get(name, name)
        if name == "environment" and isinstance(item, Mapping):
            result[normalized] = _runtime_environment(item)
        else:
            result[normalized] = item
    return result


def _dataflow_request_name(request_id: str) -> str:
    return "artio-orchestra-{}".format(sha256(request_id.encode("utf-8")).hexdigest()[:32])


def _runtime_environment(value: Mapping[str, Any]):
    map_fields = {"additionalUserLabels"}
    result = {}
    for name, item in value.items():
        if name in map_fields:
            result["additional_user_labels"] = item
            continue
        normalized = []
        for character in name:
            if character.isupper():
                normalized.extend(("_", character.lower()))
            else:
                normalized.append(character)
        result["".join(normalized)] = item
    return result


def _state_name(value: Any) -> str:
    if value is None:
        return "UNKNOWN"
    raw = getattr(value, "name", value)
    if isinstance(raw, int):
        raw = getattr(value, "value", raw)
    return str(raw).split(".")[-1].removeprefix("JOB_STATE_").upper()


def _inject_request_id(input_data: str, field: str, request_id: str) -> str:
    if not field or any(not part.strip() for part in field.split(".")):
        raise ValueError("target_ref.request_id_field must be a non-empty field path")
    try:
        payload = json.loads(input_data)
    except json.JSONDecodeError as error:
        raise ValueError(
            "target_ref.input_data must be a JSON object when request_id_field is set"
        ) from error
    if not isinstance(payload, dict):
        raise ValueError(
            "target_ref.input_data must be a JSON object when request_id_field is set"
        )
    target = payload
    parts = field.split(".")
    for part in parts[:-1]:
        value = target.get(part)
        if not isinstance(value, dict):
            raise ValueError("target_ref.request_id_field must address an object")
        target = value
    leaf = parts[-1]
    if leaf in target:
        raise ValueError("target_ref.request_id_field must not overwrite input data")
    target[leaf] = request_id
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)


def _inject_object(input_data: str, field: str, value: object) -> str:
    try:
        payload = json.loads(input_data)
    except json.JSONDecodeError as error:
        raise ValueError(
            "target_ref.input_data must be a JSON object for governance handoff"
        ) from error
    if not isinstance(payload, dict):
        raise ValueError(
            "target_ref.input_data must be a JSON object for governance handoff"
        )
    if field in payload:
        raise ValueError("target_ref.input_data reserves {}".format(field))
    payload[field] = value
    return json.dumps(payload, separators=(",", ":"), sort_keys=True)