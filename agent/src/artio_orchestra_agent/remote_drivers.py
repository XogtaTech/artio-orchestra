import logging
from dataclasses import dataclass, replace
from enum import Enum
from time import monotonic
from typing import Dict, Mapping, Optional, Protocol

from artio_orchestra_core import ExecutionMode, RuntimeType

from artio_orchestra_agent.drivers import DriverResult, JobNotStarted, TakenOver
from artio_orchestra_agent.generic_dag import ExecutionPlan
from artio_orchestra_agent.governance import GovernanceHandoffManager
from artio_orchestra_agent.provider_retry import SubmissionUnknown, is_definite, kind_of

LOGGER = logging.getLogger(__name__)

#: How long a service has to say that it does not know an execution, or may not
#: be asked, before the run is ended: right after a submission it can be wrong.
REFUSED_SECONDS = 300.0
#: How long without any answer before the run is ended.
UNANSWERED_SECONDS = 4 * 3600.0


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


@dataclass
class _Unanswered:
    """An execution whose service did not answer, or not with its status."""

    since: float
    refused_since: Optional[float] = None
    ask_again: float = 0.0


@dataclass(frozen=True)
class RemoteExecution:
    handle: str
    runtime_type: RuntimeType
    #: The journal has the handle.
    journalled: bool = True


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
        ask_again_seconds: float = 15.0,
        refused_seconds: float = REFUSED_SECONDS,
        unanswered_seconds: float = UNANSWERED_SECONDS,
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
        self._ask_again_seconds = ask_again_seconds
        self._refused_seconds = refused_seconds
        self._unanswered_seconds = unanswered_seconds
        self._unanswered: Dict[str, _Unanswered] = {}
        #: The execution journal: a dispatch it has as held was never submitted.
        self.journal = None

    @property
    def runtime_types(self):
        return tuple(self._clients)

    @property
    def journals_launches(self) -> bool:
        return self.journal is not None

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
            if self.journal is not None and not self.journal.job_starts(plan.message_id):
                raise TakenOver("another process of this Agent has dispatch {}".format(plan.message_id))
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
            except SubmissionUnknown as error:
                return self._not_submitted(
                    plan, governance_attributes if governed else b"",
                    "the service did not say whether it took the job ({}), and would run it again if it were sent "
                    "again. It may be running there, or have run".format(error))
            except Exception as error:
                # A job that is not there, or that the Agent may not start, is
                # not there for the next process either. To raise would stop
                # this one, and each after it, and the run would never end.
                if not is_definite(error):
                    raise
                return self._not_submitted(
                    plan, governance_attributes if governed else b"",
                    "the service refused to start the job ({})".format(kind_of(error)))
            if not handle:
                raise RuntimeError("managed service returned an empty execution handle")
            # Known here first: if the journal does not answer, this process
            # still knows that it has submitted the job, and as what.
            execution = RemoteExecution(
                handle=handle, runtime_type=plan.runtime_type, journalled=self._execution_store is None)
            self._executions[plan.message_id] = execution
        if not execution.journalled:
            self._execution_store.attach_remote_handle(plan.message_id, plan.runtime_type, execution.handle)
            execution = self._executions[plan.message_id] = replace(execution, journalled=True)
        unanswered = self._unanswered.get(plan.message_id)
        if unanswered is not None and monotonic() < unanswered.ask_again:
            return None
        try:
            status = client.poll_status(execution.handle)
            if status in {RemoteStatus.PENDING, RemoteStatus.RUNNING}:
                self._unanswered.pop(plan.message_id, None)
                return None
            result = client.fetch_result(execution.handle)
        except Exception as error:
            # The question failed, not the job. To raise would cancel a job
            # that may be running well, or be about to commit; it goes on, and
            # so does the Agent, until it is clear that no answer will come. Only the kind of error is logged: a library's
            # message can carry a URL or a credential.
            LOGGER.warning(
                "could not ask how the %s execution of dispatch %s is doing (%s); asking again in %gs",
                plan.runtime_type.value, plan.message_id, type(error).__name__, self._ask_again_seconds,
            )
            now = monotonic()
            unanswered = self._unanswered.setdefault(plan.message_id, _Unanswered(now))
            unanswered.ask_again = now + self._ask_again_seconds
            if not is_definite(error):
                unanswered.refused_since = None
            elif unanswered.refused_since is None:
                unanswered.refused_since = now
            if unanswered.refused_since is not None and now - unanswered.refused_since >= self._refused_seconds:
                why = "its service does not know the execution, or does not let the Agent ask"
            elif now - unanswered.since >= self._unanswered_seconds:
                why = "its service has not answered for {:g} hours".format(self._unanswered_seconds / 3600)
            else:
                return None
            self._executions.pop(plan.message_id, None)
            self._unanswered.pop(plan.message_id, None)
            return DriverResult(
                exit_code=1,
                extra_attributes=governance_attributes if governed else b"",
                error="the end of the remote execution {} is not known: {} ({}). It may still be running there".format(
                    execution.handle, why, type(error).__name__),
            )
        self._executions.pop(plan.message_id, None)
        self._unanswered.pop(plan.message_id, None)
        if status is RemoteStatus.SUCCEEDED:
            return (
                replace(result, extra_attributes=governance_attributes)
                if governed
                else result
            )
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

    @staticmethod
    def _not_submitted(plan: ExecutionPlan, attributes: bytes, error: str) -> DriverResult:
        LOGGER.warning("the %s job of dispatch %s: %s", plan.runtime_type.value, plan.message_id, error)
        return DriverResult(exit_code=1, extra_attributes=attributes, error=error)

    def cancel(self, message_id: str) -> None:
        self._unanswered.pop(message_id, None)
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
