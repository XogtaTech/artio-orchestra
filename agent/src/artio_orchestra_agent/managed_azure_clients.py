import json
from typing import Any, Dict, Mapping, Optional

from artio_orchestra_agent.drivers import DriverResult
from artio_orchestra_agent.governance import managed_handoff
from artio_orchestra_agent.managed_results import store_result
from artio_orchestra_agent.postgres_managed_results import PostgresManagedResultStore
from artio_orchestra_agent.provider_retry import SubmissionUnknown, call_with_retries, submit_once
from artio_orchestra_agent.remote_drivers import RemoteStatus


class AzureFunctionManagedClient:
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
        _require(target_ref, "http_conn_id")
        endpoint = _endpoint(_require(target_ref, "endpoint"))
        payload = _json_object(target_ref, "payload", required=False)
        governance = managed_handoff(extra_attributes)
        if governance is not None:
            payload["artio_orchestra_governance_handoff"] = governance
        headers = {"Idempotency-Key": request_id} if request_id else None
        response = self._retry(
            lambda: submit_once(lambda: self._client.post(endpoint, json=payload, headers=headers)))
        invocation_id = _invocation_id(response)
        handle = json.dumps(
            {"endpoint": endpoint, "invocation_id": invocation_id},
            separators=(",", ":"),
            sort_keys=True,
        )
        status_code = int(getattr(response, "status_code", 0))
        # 202 says that the work was taken on, not that it is done, as a
        # durable function answers. How it ends cannot be seen from here.
        succeeded = 200 <= status_code < 300 and status_code != 202
        body = str(getattr(response, "text", "") or "")
        result = DriverResult(
            exit_code=0 if succeeded else 1,
            outputs={
                "endpoint": endpoint,
                "invocation_id": invocation_id,
                "response": body,
            },
            error=(
                None
                if succeeded
                else "Azure Functions accepted the work (HTTP 202) and did not say how it ended: it may still be "
                "running there. Orchestra runs functions that answer when they are done"
                if status_code == 202
                else "Azure Functions invocation failed: HTTP {}".format(status_code)
            ),
        )
        self._results[handle] = result
        store_result(self._result_store, handle, result)
        return handle

    def poll_status(self, handle: str) -> RemoteStatus:
        result = self._result(handle)
        return RemoteStatus.SUCCEEDED if result.exit_code == 0 else RemoteStatus.FAILED

    def fetch_result(self, handle: str) -> DriverResult:
        _azure_function_handle(handle)
        # The stored copy stays: until the outcome is reported and the journal
        # says so, an Agent that stops here must be able to read it again. The
        # retention purge removes it once the execution is over.
        result = self._result(handle)
        self._results.pop(handle, None)
        return result

    def cancel(self, handle: str) -> None:
        _azure_function_handle(handle)
        self._results.pop(handle, None)

    def _result(self, handle: str) -> DriverResult:
        _azure_function_handle(handle)
        result = self._results.get(handle)
        if result is None and self._result_store is not None:
            result = self._result_store.peek(handle)
        if result is None:
            raise ValueError("unknown Azure Functions execution handle")
        return result


def _require(target_ref: Mapping[str, str], name: str) -> str:
    value = target_ref.get(name, "")
    if not isinstance(value, str) or not value.strip():
        raise ValueError("target_ref requires {}".format(name))
    return value.strip()


def _endpoint(value: str) -> str:
    if "://" in value or value.startswith("//") or "?" in value or "#" in value:
        raise ValueError("target_ref.endpoint must be a relative URL without query or fragment")
    endpoint = value.lstrip("/")
    if not endpoint:
        raise ValueError("target_ref.endpoint must not be empty")
    return endpoint


def _json_object(
    target_ref: Mapping[str, str], name: str, required: bool = True
) -> Dict[str, Any]:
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
    return value


def _invocation_id(response: Any) -> str:
    headers = getattr(response, "headers", {})
    invocation_id = str(
        headers.get("x-functions-execution-id")
        or headers.get("x-ms-request-id")
        or headers.get("request-id")
        or ""
    ).strip()
    if not invocation_id:
        raise SubmissionUnknown("Azure Functions returned no invocation identifier")
    return invocation_id


def _azure_function_handle(handle: str):
    try:
        value = json.loads(handle)
    except json.JSONDecodeError as error:
        raise ValueError("invalid Azure Functions execution handle") from error
    if (
        not isinstance(value, dict)
        or not value.get("endpoint")
        or not value.get("invocation_id")
    ):
        raise ValueError("invalid Azure Functions execution handle")
    return value