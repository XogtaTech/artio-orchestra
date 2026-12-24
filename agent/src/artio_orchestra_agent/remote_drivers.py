from dataclasses import dataclass, replace
from enum import Enum
from typing import Dict, Mapping, Protocol

from artio_orchestra_core import ExecutionMode, RuntimeType

from artio_orchestra_agent.drivers import DriverResult, JobNotStarted
from artio_orchestra_agent.generic_dag import ExecutionPlan
from artio_orchestra_agent.governance import GovernanceHandoffManager


class RemoteStatus(str, Enum):
    PENDING = "PENDING"
    RUNNING = "RUNNING"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"


class ManagedServiceClient(Protocol):
    def submit(
        self,
        target_ref: Mapping[str, str],
        identity_ref: str,
        extra_attributes: bytes,
        request_id: str = "",
    ) -> str:
        ...

    def poll_status(self, handle: str) -> RemoteStatus:
        ...

    def fetch_result(self, handle: str) -> DriverResult:
        ...

    def cancel(self, handle: str) -> None:
        ...


@dataclass(frozen=True)
class RemoteExecution:
    handle: str
    runtime_type: RuntimeType


class ManagedServiceDriver:
    SUPPORTED_RUNTIMES = {
        RuntimeType.DATABRICKS,
        RuntimeType.LAMBDA,
        RuntimeType.DATAFLOW,
        RuntimeType.CLOUD_FUNCTION,
        RuntimeType.EMR,
        RuntimeType.DATAPROC,
        RuntimeType.GLUE,
        RuntimeType.AZURE_SYNAPSE,
        RuntimeType.AZURE_FUNCTIONS,
    }

    def __init__(
        self,
        clients: Mapping[RuntimeType, ManagedServiceClient],
        execution_store=None,
        governance=None,
    ) -> None:
        unsupported = set(clients) - self.SUPPORTED_RUNTIMES
        if unsupported:
            raise ValueError(
                "unsupported remote clients: {}".format(
                    ", ".join(sorted(item.value for item in unsupported))
                )
            )
        self._clients = dict(clients)
        self._executions: Dict[str, RemoteExecution] = {}
        self._execution_store = execution_store
        self._governance = governance or GovernanceHandoffManager()

    @property
    def runtime_types(self):
        return tuple(self._clients)

    def advance(self, plan: ExecutionPlan):
        if plan.execution_mode is not ExecutionMode.REMOTE:
            raise JobNotStarted("managed-service driver only accepts REMOTE work")
        try:
            client = self._clients[plan.runtime_type]
        except KeyError as error:
            raise JobNotStarted(
                "no managed-service client for {}".format(plan.runtime_type.value)
            ) from error
        try:
            governance_attributes = self._governance.prepare_remote(plan)
        except ValueError as error:
            raise JobNotStarted(str(error)) from error
        governed = governance_attributes != plan.extra_attributes
        execution = self._executions.get(plan.message_id)
        if execution is None and self._execution_store is not None:
            persisted = self._execution_store.find(plan.message_id)
            if persisted is not None and persisted.remote_handle is not None:
                execution = RemoteExecution(
                    handle=persisted.remote_handle,
                    runtime_type=persisted.runtime_type,
                )
                self._executions[plan.message_id] = execution
        if execution is None:
            try:
                handle = client.submit(
                    plan.target_ref,
                    plan.runtime_identity_ref,
                    governance_attributes,
                    request_id=plan.message_id,
                )
            except ValueError as error:
                # The clients check target_ref before they call the service,
                # and say what is wrong with a plain ValueError. A subclass is
                # some library's, and may come from reading a response.
                if type(error) is not ValueError:
                    raise
                raise JobNotStarted(str(error)) from error
            if not handle:
                raise RuntimeError("managed service returned an empty execution handle")
            if self._execution_store is not None:
                self._execution_store.attach_remote_handle(
                    plan.message_id,
                    plan.runtime_type,
                    handle,
                )
            execution = RemoteExecution(handle=handle, runtime_type=plan.runtime_type)
            self._executions[plan.message_id] = execution
        status = client.poll_status(execution.handle)
        if status in {RemoteStatus.PENDING, RemoteStatus.RUNNING}:
            return None
        try:
            if status is RemoteStatus.SUCCEEDED:
                result = client.fetch_result(execution.handle)
                return (
                    replace(result, extra_attributes=governance_attributes)
                    if governed
                    else result
                )
            result = client.fetch_result(execution.handle)
            if result.exit_code == 0:
                return DriverResult(
                    exit_code=1,
                    extra_attributes=result.extra_attributes,
                    outputs=result.outputs,
                    artifact_refs=result.artifact_refs,
                    produced_datasets=result.produced_datasets,
                    downstream_signals=result.downstream_signals,
                    metrics=result.metrics,
                    error=result.error or "remote execution {}".format(status.value.lower()),
                )
            return (
                replace(result, extra_attributes=governance_attributes)
                if governed
                else result
            )
        finally:
            self._executions.pop(plan.message_id, None)

    def cancel(self, message_id: str) -> None:
        execution = self._executions.pop(message_id, None)
        if execution is None and self._execution_store is not None:
            persisted = self._execution_store.find(message_id)
            if persisted is not None and persisted.remote_handle is not None:
                execution = RemoteExecution(
                    handle=persisted.remote_handle,
                    runtime_type=persisted.runtime_type,
                )
        if execution is None:
            return
        self._clients[execution.runtime_type].cancel(execution.handle)
