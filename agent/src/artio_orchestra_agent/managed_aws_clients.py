import json
from base64 import b64encode
from typing import Any, Dict, Mapping, Optional

from artio_orchestra_agent.drivers import DriverResult
from artio_orchestra_agent.governance import managed_handoff
from artio_orchestra_agent.managed_results import store_result
from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
from artio_orchestra_agent.provider_retry import SubmissionUnknown, call_with_retries, submit_once
from artio_orchestra_agent.remote_drivers import RemoteStatus


class LambdaManagedClient:
    def __init__(
        self,
        client: Any,
        result_store: Optional[PostgresManagedResultStore] = None,
        retry: Any = call_with_retries,
    ) -> None:
        self._client = client
        self._results: Dict[str, DriverResult] = {}
        self._result_store = result_store
        self._retry = retry

    def submit(
        self,
        target_ref: Mapping[str, str],
        identity_ref: str,
        extra_attributes: bytes,
        request_id: str = "",
    ) -> str:
        function_name = _require(target_ref, "function_name")
        invocation_type = target_ref.get("invocation_type", "RequestResponse")
        if invocation_type != "RequestResponse":
            raise ValueError("Lambda invocation_type must be RequestResponse")
        payload = target_ref.get("payload", "{}")
        governance = managed_handoff(extra_attributes)
        if governance is not None:
            try:
                payload_object = json.loads(payload)
            except json.JSONDecodeError as error:
                raise ValueError("Lambda payload must be JSON for governance handoff") from error
            if not isinstance(payload_object, dict):
                raise ValueError("Lambda payload must be a JSON object for governance handoff")
            payload_object["artio_orchestra_governance_handoff"] = governance
            payload = json.dumps(payload_object, separators=(",", ":"), sort_keys=True)
        request = {
            "FunctionName": function_name,
            "InvocationType": invocation_type,
            "Payload": payload.encode("utf-8"),
        }
        if request_id:
            request["ClientContext"] = b64encode(
                json.dumps(
                    {"custom": {"artio_orchestra_request_id": request_id}},
                    separators=(",", ":"),
                    sort_keys=True,
                ).encode("utf-8")
            ).decode("ascii")
        response = self._retry(lambda: submit_once(lambda: self._client.invoke(**request)))
        request_id = str(
            response.get("ResponseMetadata", {}).get("RequestId", "")
        ).strip()
        if not request_id:
            raise SubmissionUnknown("Lambda returned no request identifier")
        handle = json.dumps(
            {"function_name": function_name, "request_id": request_id},
            separators=(",", ":"),
            sort_keys=True,
        )
        function_error = response.get("FunctionError")
        body = _read_payload(response.get("Payload"))
        status_code = int(response.get("StatusCode", 0))
        succeeded = 200 <= status_code < 300 and not function_error
        result = DriverResult(
            exit_code=0 if succeeded else 1,
            outputs={
                "function_name": function_name,
                "request_id": request_id,
                "payload": body,
            },
            error=(
                None
                if succeeded
                else "Lambda invocation failed: {}".format(
                    function_error or "HTTP {}".format(status_code)
                )
            ),
        )
        self._results[handle] = result
        store_result(self._result_store, handle, result)
        return handle

    def poll_status(self, handle: str) -> RemoteStatus:
        result = self._result(handle)
        return RemoteStatus.SUCCEEDED if result.exit_code == 0 else RemoteStatus.FAILED

    def fetch_result(self, handle: str) -> DriverResult:
        _lambda_handle(handle)
        # The stored copy stays: until the outcome is reported and the journal
        # says so, an Agent that stops here must be able to read it again. The
        # retention purge removes it once the execution is over.
        result = self._result(handle)
        self._results.pop(handle, None)
        return result

    def cancel(self, handle: str) -> None:
        self._results.pop(handle, None)

    def _result(self, handle: str) -> DriverResult:
        _lambda_handle(handle)
        result = self._results.get(handle)
        if result is None and self._result_store is not None:
            result = self._result_store.peek(handle)
        if result is None:
            raise ValueError("unknown Lambda execution handle")
        return result


class GlueManagedClient:
    REQUEST_ID_ARGUMENT = "--artio-orchestra-request-id"
    GOVERNANCE_ARGUMENT = "--artio-orchestra-governance-handoff"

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
        job_name = _require(target_ref, "job_name")
        arguments = _json_object(target_ref, "arguments", required=False)
        if self.REQUEST_ID_ARGUMENT in arguments:
            raise ValueError(
                "target_ref.arguments reserves {}".format(self.REQUEST_ID_ARGUMENT)
            )
        governance = managed_handoff(extra_attributes)
        if governance is not None:
            if self.GOVERNANCE_ARGUMENT in arguments:
                raise ValueError(
                    "target_ref.arguments reserves {}".format(
                        self.GOVERNANCE_ARGUMENT
                    )
                )
            arguments[self.GOVERNANCE_ARGUMENT] = json.dumps(
                governance, separators=(",", ":"), sort_keys=True
            )
        if request_id:
            arguments[self.REQUEST_ID_ARGUMENT] = request_id
        request = {"JobName": job_name}
        if arguments:
            request["Arguments"] = arguments

        def start():
            # Before every attempt: one that ended with an error 500, or
            # without an answer, can have started the run.
            existing = self._find_existing_run(job_name, request_id) if request_id else None
            return existing or self._started(job_name, self._client.start_job_run(**request))

        return self._retry(start)

    @staticmethod
    def _started(job_name: str, response: Mapping[str, Any]) -> str:
        run_id = str(response.get("JobRunId", "")).strip()
        if not run_id:
            raise RuntimeError("Glue returned no job run identifier")
        return json.dumps(
            {"job_name": job_name, "run_id": run_id},
            separators=(",", ":"),
            sort_keys=True,
        )

    MAX_SCAN_PAGES = 10
    PAGE_SIZE = 100

    def _find_existing_run(self, job_name: str, request_id: str):
        get_job_runs = getattr(self._client, "get_job_runs", None)
        if get_job_runs is None:
            return None
        next_token = None
        # Glue returns runs newest-first; the reconciliation scan walks pages
        # until the marker is found, the token chain ends, or the page budget
        # is exhausted instead of silently ignoring older runs.
        for _ in range(self.MAX_SCAN_PAGES):
            response = self._retry(
                lambda token=next_token: (
                    get_job_runs(JobName=job_name, MaxResults=self.PAGE_SIZE, NextToken=token)
                    if token
                    else get_job_runs(JobName=job_name, MaxResults=self.PAGE_SIZE)
                )
            )
            for job_run in response.get("JobRuns", []):
                arguments = job_run.get("Arguments", {})
                if arguments.get(self.REQUEST_ID_ARGUMENT) == request_id:
                    run_id = str(job_run.get("Id", "")).strip()
                    if run_id:
                        return json.dumps(
                            {"job_name": job_name, "run_id": run_id},
                            separators=(",", ":"),
                            sort_keys=True,
                        )
            next_token = str(response.get("NextToken", "")).strip()
            if not next_token:
                break
        return None

    def poll_status(self, handle: str) -> RemoteStatus:
        state = str(self._job_run(handle).get("JobRunState") or "").upper()
        if not state:
            raise RuntimeError("Glue returned no job run state")
        if state in {"STARTING", "WAITING"}:
            return RemoteStatus.PENDING
        if state in {"RUNNING", "STOPPING"}:
            return RemoteStatus.RUNNING
        if state == "SUCCEEDED":
            return RemoteStatus.SUCCEEDED
        if state == "STOPPED":
            return RemoteStatus.CANCELLED
        return RemoteStatus.FAILED

    def fetch_result(self, handle: str) -> DriverResult:
        job_run = self._job_run(handle)
        state = str(job_run.get("JobRunState", "")).upper()
        value = _glue_handle(handle)
        succeeded = state == "SUCCEEDED"
        return DriverResult(
            exit_code=0 if succeeded else 1,
            outputs={"job_name": value["job_name"], "run_id": value["run_id"]},
            error=(
                None
                if succeeded
                else str(job_run.get("ErrorMessage") or "Glue job ended in {}".format(state))
            ),
        )

    def cancel(self, handle: str) -> None:
        value = _glue_handle(handle)
        self._retry(
            lambda: self._client.batch_stop_job_run(
                JobName=value["job_name"], JobRunIds=[value["run_id"]]
            )
        )

    def _job_run(self, handle: str):
        value = _glue_handle(handle)
        response = self._retry(
            lambda: self._client.get_job_run(
                JobName=value["job_name"],
                RunId=value["run_id"],
                PredecessorsIncluded=False,
            )
        )
        job_run = response.get("JobRun")
        if not isinstance(job_run, Mapping):
            raise RuntimeError("Glue returned no job run status")
        return job_run


def _require(target_ref: Mapping[str, str], name: str) -> str:
    value = target_ref.get(name, "")
    if not isinstance(value, str) or not value.strip():
        raise ValueError("target_ref requires {}".format(name))
    return value.strip()


def _json_object(
    target_ref: Mapping[str, str], name: str, required: bool = True
) -> Dict[str, str]:
    raw = target_ref.get(name, "")
    if not raw and not required:
        return {}
    if not isinstance(raw, str) or not raw.strip():
        raise ValueError("target_ref requires {}".format(name))
    try:
        value = json.loads(raw)
    except json.JSONDecodeError as error:
        raise ValueError("target_ref.{} must be valid JSON".format(name)) from error
    if not isinstance(value, dict):
        raise ValueError("target_ref.{} must be a JSON object".format(name))
    if any(
        not isinstance(key, str) or not isinstance(item, str)
        for key, item in value.items()
    ):
        raise ValueError("target_ref.{} values must be strings".format(name))
    return value


def _lambda_handle(handle: str):
    value = _handle_object(handle, "Lambda")
    if not value.get("function_name") or not value.get("request_id"):
        raise ValueError("invalid Lambda execution handle")
    return value


def _glue_handle(handle: str):
    value = _handle_object(handle, "Glue")
    if not value.get("job_name") or not value.get("run_id"):
        raise ValueError("invalid Glue execution handle")
    return value


def _handle_object(handle: str, provider: str):
    try:
        value = json.loads(handle)
    except json.JSONDecodeError as error:
        raise ValueError("invalid {} execution handle".format(provider)) from error
    if not isinstance(value, dict):
        raise ValueError("invalid {} execution handle".format(provider))
    return value


def _read_payload(payload: Any) -> str:
    if payload is None:
        return ""
    value = payload.read() if hasattr(payload, "read") else payload
    if isinstance(value, bytes):
        return value.decode("utf-8", errors="replace")
    return str(value)
