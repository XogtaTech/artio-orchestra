import errno
import logging
import subprocess
import threading
from base64 import b64encode
from dataclasses import dataclass, field, replace
from os import environ
from os import killpg
from pathlib import Path
from signal import SIGKILL
from time import monotonic
from typing import (
    Any,
    Callable,
    Dict,
    Iterable,
    List,
    Mapping,
    Optional,
    Protocol,
    Sequence,
    runtime_checkable,
)

from artio_orchestra_core import ExecutionMode, RuntimeType

from artio_orchestra_agent.generic_dag import ExecutionPlan
from artio_orchestra_agent.governance import GovernanceHandoff, GovernanceHandoffManager
from artio_orchestra_agent.isolation import Isolation, job_environment
from artio_orchestra_agent.isolation import unavailable as isolation_unavailable
from artio_orchestra_agent.local_process import JobProcess, end_groups, group_exists
from artio_orchestra_agent.run_state import OUTPUT_CUT

LOGGER = logging.getLogger(__name__)


@dataclass(frozen=True)
class PreemptionNotice:
    reason: str
    checkpoint_ref: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.reason.strip():
            raise ValueError("preemption reason is required")


@dataclass(frozen=True)
class DriverResult:
    exit_code: int
    extra_attributes: bytes = b""
    outputs: Dict[str, str] = field(default_factory=dict)
    artifact_refs: List[str] = field(default_factory=list)
    produced_datasets: List[str] = field(default_factory=list)
    downstream_signals: List[str] = field(default_factory=list)
    metrics: Dict[str, float] = field(default_factory=dict)
    error: Optional[str] = None
    governance_handoff: Optional[GovernanceHandoff] = None
    #: The Agent stopped the job (its timeout): the exit code is not its own.
    interrupted: bool = False
    #: Nothing of the job ran in this attempt; ``error`` says why.
    not_started: bool = False
    #: What a person does about a run that waits for one, when it is not what
    #: such runs have in common.
    guidance: str = ""
    preemption: Optional[PreemptionNotice] = None


class JobNotStarted(ValueError):
    """The dispatch asks for something that cannot be run, and nothing of it
    was: the job is at fault, so its run fails and the Agent goes on.

    A fault of the Agent's own (its database, its disk, too many processes) is
    never one of these: another attempt, or another Agent, can run the job."""


class TakenOver(RuntimeError):
    """Another process of this Agent has the dispatch now: its job is not to be
    started here."""


#: Why the operating system will not start a program, when the program named is
#: the reason. Anything else (no memory, no processes, no files left) is the
#: host's.
_NOT_A_PROGRAM = {
    errno.ENOENT, errno.EACCES, errno.ENOEXEC, errno.ENOTDIR, errno.EISDIR,
    errno.ELOOP, errno.ENAMETOOLONG, errno.E2BIG,
}


class RuntimeDriver(Protocol):
    def execute(self, plan: ExecutionPlan) -> DriverResult:
        ...


@runtime_checkable
class ResumableRuntimeDriver(Protocol):
    def advance(self, plan: ExecutionPlan) -> Optional[DriverResult]:
        ...

    def cancel(self, message_id: str) -> None:
        ...


@runtime_checkable
class CheckpointingRuntimeDriver(Protocol):
    def checkpoint(self, plan: ExecutionPlan) -> Optional[str]:
        ...

    def resume(self, plan: ExecutionPlan, checkpoint_ref: str) -> Optional[DriverResult]:
        ...


class DriverRegistry:
    def __init__(self) -> None:
        self._drivers: Dict[RuntimeType, object] = {}

    def register(self, runtime_types: Iterable[RuntimeType], driver: object) -> None:
        for runtime_type in runtime_types:
            if runtime_type in self._drivers:
                raise ValueError("driver already registered for {}".format(runtime_type.value))
            self._drivers[runtime_type] = driver

    def drivers(self) -> List[object]:
        return list({id(driver): driver for driver in self._drivers.values()}.values())

    def resolve(self, runtime_type: RuntimeType) -> object:
        try:
            return self._drivers[runtime_type]
        except KeyError as error:
            raise JobNotStarted("no driver registered for {}".format(runtime_type.value)) from error

    @classmethod
    def with_local_driver(cls, driver: RuntimeDriver) -> "DriverRegistry":
        registry = cls()
        registry.register(LocalCommandDriver.SUPPORTED_RUNTIMES, driver)
        return registry


CommandRunner = Callable[
    [Sequence[str], Mapping[str, str], Optional[int], bytes], DriverResult
]

MAX_CAPTURE_BYTES = 1_048_576
#: How much of the end of a truncated stream is kept. A job says how it ended
#: last (artio-run's committed-run report is the last lines of its stderr), so
#: the end of a long stream matters more than its middle.
TAIL_CAPTURE_BYTES = 65_536
_TRUNCATION_NOTICE = "\n" + OUTPUT_CUT + " {} bytes; the last {} bytes follow]\n"


class _BoundedCapture:
    """Drain a pipe in the background, keeping at most ``limit`` bytes: the
    beginning of the stream and, once it overflows, its end.

    Everything between is discarded so chatty jobs cannot exhaust agent memory
    while the process is still running.
    """

    def __init__(self, stream, limit: int = MAX_CAPTURE_BYTES, tail: int = TAIL_CAPTURE_BYTES) -> None:
        self._stream = stream
        self._limit = limit
        self._tail_limit = min(tail, limit // 2)
        self._head_limit = limit - self._tail_limit
        self._buffer = bytearray()
        self._tail = bytearray()
        self._received = 0
        self._log_file = None

    def tee_to(self, log_file) -> None:
        """Mirror every drained chunk to an append-mode binary file."""
        self._log_file = log_file

    def _log(self, chunk: bytes) -> None:
        """A log that cannot be written must not end the job: with nobody at
        the other end of its pipe it fails at its next line. Nor may what it
        said be lost: how its run is reported is read from it."""
        if self._log_file is None:
            return
        try:
            self._log_file.write(chunk)
            self._log_file.flush()
        except (OSError, ValueError) as error:  # a full disk; closed, as its job is over
            LOGGER.warning("the log file of a job is not written any further (%s); the job goes on", error)
            self._log_file = None

    def run(self) -> None:
        # read1 returns whatever is available instead of waiting for a full
        # buffer, so streamed output reaches the log while the job runs.
        read_chunk = getattr(self._stream, "read1", self._stream.read)
        try:
            while True:
                chunk = read_chunk(65536)
                if not chunk:
                    break
                self._received += len(chunk)
                self._log(chunk)
                room = self._head_limit - len(self._buffer)
                if room > 0:
                    self._buffer.extend(chunk[:room])
                    chunk = chunk[room:]
                if chunk and self._tail_limit:
                    self._tail.extend(chunk)
                    del self._tail[: max(0, len(self._tail) - self._tail_limit)]
        finally:
            self._stream.close()

    def value(self) -> str:
        if self._received <= self._limit:
            return (self._buffer + self._tail).decode("utf-8", errors="replace")
        return (
            self._buffer.decode("utf-8", errors="replace")
            + _TRUNCATION_NOTICE.format(self._limit, len(self._tail))
            + self._tail.decode("utf-8", errors="replace")
        )


def _drain(
    process: subprocess.Popen,
    log_file=None,
) -> "tuple[tuple[_BoundedCapture, _BoundedCapture], list[threading.Thread]]":
    captures = (
        _BoundedCapture(process.stdout),
        _BoundedCapture(process.stderr),
    )
    if log_file is not None:
        for capture in captures:
            capture.tee_to(log_file)
    # Daemons: a process that left the job's group can hold a pipe open for
    # ever, and must not hold the Agent.
    threads = [threading.Thread(target=capture.run, daemon=True) for capture in captures]
    for thread in threads:
        thread.start()
    return captures, threads


class LocalCommandDriver:
    SUPPORTED_RUNTIMES = {
        RuntimeType.PYTHON,
        RuntimeType.JAR,
        RuntimeType.SHELL,
        RuntimeType.SPARK,
        RuntimeType.SQL,
        RuntimeType.CONTAINER,
    }

    def __init__(
        self,
        runner: Optional[CommandRunner] = None,
        governance: Optional[GovernanceHandoffManager] = None,
        log_directory: Optional[Path] = None,
        isolation: Optional[Isolation] = None,
    ) -> None:
        if log_directory is not None and not str(log_directory).strip():
            raise ValueError("log directory must not be empty")
        self._runner = runner
        self._governance = governance or GovernanceHandoffManager()
        self._log_directory = Path(log_directory) if log_directory else None
        # What a job may see of the Agent (artio_orchestra_agent.isolation).
        # Not given: no sandbox, and jobs one at a time.
        self._isolation = isolation or isolation_unavailable()
        # Held for the whole run of a job when jobs cannot be isolated, so
        # no two runs' credentials exist at once.
        self._serial = threading.Lock()

    @property
    def isolation(self) -> Isolation:
        return self._isolation

    def _job_environment(self, environment: Mapping[str, str], extra_attributes: bytes) -> Dict[str, str]:
        """The allowed part of the Agent's environment, then the job's own."""
        job = job_environment(environ, environment, self._isolation.allowlist)
        job["ARTIO_ORCHESTRA_EXTRA_ATTRIBUTES_BASE64"] = b64encode(extra_attributes).decode("ascii")
        return job

    def _visible_paths(self, plan: ExecutionPlan, environment: Mapping[str, str]) -> List[str]:
        """This run's own entries under the private roots: what the Agent
        made for it, and its log file."""
        paths = list(plan.private_paths)
        log_file = environment.get("ARTIO_ORCHESTRA_JOB_LOG_FILE")
        if log_file:
            paths.append(log_file)
        return paths

    def _with_job_log(
        self, plan: ExecutionPlan, environment: Mapping[str, str]
    ) -> Dict[str, str]:
        """Attach the per-run log file path to the job environment.

        The runner tees captured output there, and the workload itself can
        append structured lines through ``ARTIO_ORCHESTRA_JOB_LOG_FILE`` while running.
        """
        if self._log_directory is None:
            return dict(environment)
        self._log_directory.mkdir(parents=True, exist_ok=True)
        return {
            **environment,
            "ARTIO_ORCHESTRA_JOB_LOG_FILE": str(self._log_directory / "{}.log".format(plan.message_id)),
        }

    def execute(self, plan: ExecutionPlan) -> DriverResult:
        if plan.execution_mode is not ExecutionMode.LOCAL_POD:
            raise ValueError("local driver only accepts LOCAL_POD work")
        if plan.runtime_type not in self.SUPPORTED_RUNTIMES:
            raise ValueError("unsupported local runtime: {}".format(plan.runtime_type.value))
        prepared, handoff = self._governance.prepare_local(plan)
        command = self._command(prepared)
        environment = self._with_job_log(prepared, prepared.environment)
        try:
            if self._runner is not None:
                result = self._runner(
                    command, environment, prepared.timeout_seconds, prepared.extra_attributes,
                )
            elif self._isolation.available:
                result = self._run(prepared, command, environment)
            else:
                with self._serial:
                    result = self._run(prepared, command, environment)
        except Exception:
            if handoff is not None:
                handoff.cleanup()
            raise
        return replace(result, governance_handoff=handoff)

    @staticmethod
    def _command(plan: ExecutionPlan) -> List[str]:
        if plan.runtime_type is RuntimeType.CONTAINER and not plan.command:
            raise ValueError(
                "container runtime requires an explicit command; Artio Orchestra does "
                "not implicitly execute declared images on the host"
            )
        if plan.command:
            return [*plan.command, *plan.args]
        if plan.runtime_type is RuntimeType.PYTHON and plan.entrypoint:
            return ["python", plan.entrypoint, *plan.args]
        if plan.runtime_type is RuntimeType.JAR and plan.artifact_ref:
            return ["java", "-jar", plan.artifact_ref, *plan.args]
        if not plan.entrypoint:
            raise ValueError("local runtime requires command or entrypoint")
        return [plan.entrypoint, *plan.args]

    def _run(self, plan: ExecutionPlan, command: Sequence[str], environment: Mapping[str, str]) -> DriverResult:
        return self._subprocess_runner(
            self._isolation.wrap(command, self._visible_paths(plan, environment)),
            self._job_environment(environment, plan.extra_attributes),
            plan.timeout_seconds,
        )

    @staticmethod
    def _subprocess_runner(
        command: Sequence[str],
        job_environment: Mapping[str, str],
        timeout_seconds: Optional[int],
    ) -> DriverResult:
        """Run ``command`` with exactly ``job_environment``: nothing of the
        Agent's is added here."""
        log_file = None
        raw_log_file = str(job_environment.get("ARTIO_ORCHESTRA_JOB_LOG_FILE", "")).strip()
        if raw_log_file:
            log_file = open(raw_log_file, "ab")
        try:
            process = subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=job_environment,
                close_fds=True,
                start_new_session=True,
            )
            captures, readers = _drain(process, log_file=log_file)
            timed_out = False
            try:
                process.wait(timeout=timeout_seconds)
            except subprocess.TimeoutExpired:
                timed_out = True
                killpg(process.pid, SIGKILL)
                process.wait()
            for reader in readers:
                reader.join()
        finally:
            if log_file is not None:
                log_file.close()
        stdout, stderr = (capture.value() for capture in captures)
        if timed_out:
            raise subprocess.TimeoutExpired(command, timeout_seconds, output=stdout)
        return DriverResult(
            exit_code=process.returncode,
            outputs={"stdout": stdout},
            error=stderr or None,
        )


@dataclass
class _LocalProcess:
    process: subprocess.Popen
    started_at: float
    timeout_seconds: Optional[int]
    governance_handoff: Optional[GovernanceHandoff]
    captures: Optional[tuple] = None
    readers: Optional[list] = None
    log_file: Optional[Any] = None
    #: Its first process, as the journal has it.
    identity: Optional[JobProcess] = None
    #: That is in the journal, or there is no journal for it to be in.
    journalled: bool = False
    #: It was said that the job waits for what its first process left.
    said: bool = False

    def running(self) -> bool:
        """Its first process, whatever still holds its output, or is left of
        its process group: that one can have started the loader in the
        background and ended. Its time limit and a cancellation end it, and
        nothing else."""
        if self.process.poll() is None:
            return True
        for reader in self.readers or []:
            reader.join(timeout=0.2)
        left = any(reader.is_alive() for reader in self.readers or []) or group_exists(self.process.pid)
        if left and not self.said:
            self.said = True
            LOGGER.info("the first process of a job, %d, has ended and others it started still run: waiting for them",
                        self.process.pid)
        return left

    def collect(self, timeout: Optional[float] = None) -> tuple:
        for reader in self.readers or []:
            reader.join(timeout)
        if self.log_file is not None:
            try:
                self.log_file.close()
            except OSError as error:  # what was written last did not fit on the disk
                LOGGER.warning("the log file of a job is not complete: %s", error)
            self.log_file = None
        stdout, stderr = (capture.value() for capture in self.captures or (None, None))
        return stdout, stderr


class InterruptibleLocalCommandDriver(LocalCommandDriver):
    def __init__(
        self,
        governance: Optional[GovernanceHandoffManager] = None,
        log_directory: Optional[Path] = None,
        isolation: Optional[Isolation] = None,
    ) -> None:
        super().__init__(governance=governance, log_directory=log_directory, isolation=isolation)
        self._processes: Dict[str, _LocalProcess] = {}
        self._cancelled = set()
        self._held = set()
        self._launching = True
        #: The execution journal (``JobJournal``), told before a
        #: job is started and what process it is. A dispatch that is not in
        #: ``_processes`` and that the journal has as held was never started.
        self.journal: Optional[Any] = None

    @property
    def journals_launches(self) -> bool:
        return self.journal is not None

    def hold_launches(self) -> None:
        """Start no job from here on; those that run go on."""
        self._launching = False

    def running(self) -> List[str]:
        """The dispatches whose job was started here and is not reported yet."""
        return list(self._processes)

    def ended(self, message_id: str) -> Optional[DriverResult]:
        """How a job ended, if it has by itself."""
        execution = self._processes.get(message_id)
        return None if execution is None or execution.running() else self._finish(message_id, execution)

    def interrupt(self, reason: str) -> Dict[str, DriverResult]:
        """End every job, all at once, and say how each ended. One whose
        processes could not be ended is not among them: it may still commit."""
        executions = dict(self._processes)
        still = set(end_groups(execution.process for execution in executions.values()))
        results = {}
        for message_id, execution in executions.items():
            if execution.process.pid in still:
                LOGGER.error("the job of dispatch %s cannot be ended: process %d", message_id, execution.process.pid)
                continue
            results[message_id] = self._interrupted(message_id, execution, reason)
        return results

    def _interrupted(self, message_id: str, execution: _LocalProcess, reason: str) -> DriverResult:
        self._cancelled.add(message_id)
        self._processes.pop(message_id, None)
        stdout, _ = execution.collect(timeout=5)
        # Its handoff goes with it, so that a governed job stopped while it
        # was committing is not taken for one that failed.
        return DriverResult(
            exit_code=1, error=reason, outputs={"stdout": stdout or ""},
            governance_handoff=execution.governance_handoff, interrupted=True,
        )

    def advance(self, plan: ExecutionPlan) -> Optional[DriverResult]:
        if plan.execution_mode is not ExecutionMode.LOCAL_POD:
            raise JobNotStarted("local driver only accepts LOCAL_POD work")
        if plan.runtime_type not in self.SUPPORTED_RUNTIMES:
            raise JobNotStarted("unsupported local runtime: {}".format(plan.runtime_type.value))
        if plan.message_id in self._cancelled:
            return DriverResult(exit_code=1, error="local execution cancelled")
        execution = self._processes.get(plan.message_id)
        if execution is None and not self._launching:
            return None
        if execution is None:
            if not self._isolation.available and self._running_other_than(plan.message_id):
                # Without isolation one job could read another's credentials:
                # this one waits, unlaunched, until the running one ends.
                if plan.message_id not in self._held:
                    self._held.add(plan.message_id)
                    LOGGER.info(
                        "holding LOCAL_POD run %s until the running job ends: jobs run one at a "
                        "time on an Agent that cannot isolate them (%s)",
                        plan.message_id, self._isolation.reason,
                    )
                return None
            self._held.discard(plan.message_id)
            execution = self._launch(plan)
            self._processes[plan.message_id] = execution
        if not execution.journalled and not self._journal_process(plan.message_id, execution):
            self.let_go(plan.message_id)
            raise TakenOver("another process of this Agent has dispatch {}".format(plan.message_id))
        return self.look_at(plan.message_id)

    def look_at(self, message_id: str) -> Optional[DriverResult]:
        """How a job that runs here ended, by itself or because its time is
        up. This needs nothing but this host."""
        execution = self._processes.get(message_id)
        if execution is None:
            return None
        if execution.running():
            if (
                execution.timeout_seconds is not None
                and monotonic() - execution.started_at >= execution.timeout_seconds
            ):
                if end_groups([execution.process]):
                    LOGGER.error("the job of dispatch %s timed out and cannot be ended: process %d",
                                 message_id, execution.process.pid)
                    return None
                return self._interrupted(message_id, execution, "local execution timed out")
            return None
        return self._finish(message_id, execution)

    def _running_other_than(self, message_id: str) -> bool:
        return any(
            other != message_id and execution.running()
            for other, execution in self._processes.items()
        )

    def _launch(self, plan: ExecutionPlan) -> _LocalProcess:
        try:
            self._command(plan)
            prepared, handoff = self._governance.prepare_local(plan)
        except ValueError as error:
            raise JobNotStarted(str(error)) from error
        environment = self._with_job_log(plan, prepared.environment)
        log_file = None
        if self._log_directory is not None:
            log_file = open(environment["ARTIO_ORCHESTRA_JOB_LOG_FILE"], "ab")
        command = self._isolation.wrap(self._command(prepared), self._visible_paths(prepared, environment))
        environment = self._job_environment(environment, prepared.extra_attributes)
        try:
            if self.journal is not None and not self.journal.job_starts(plan.message_id):
                raise TakenOver("another process of this Agent has dispatch {}".format(plan.message_id))
            try:
                process = self._spawn(command, environment)
            except Exception:
                if self.journal is not None:
                    self.journal.job_held(plan.message_id)
                raise
        except Exception:
            if handoff is not None:
                handoff.cleanup()
            if log_file is not None:
                log_file.close()
            raise
        # Now, while the number is certainly its own: the journal may not
        # answer before the process has ended.
        identity = JobProcess.of(process.pid)
        captures, readers = _drain(process, log_file=log_file)
        return _LocalProcess(
            process=process,
            identity=identity,
            started_at=monotonic(),
            timeout_seconds=prepared.timeout_seconds,
            governance_handoff=handoff,
            captures=captures,
            readers=readers,
            log_file=log_file,
        )

    def _journal_process(self, message_id: str, execution: _LocalProcess) -> bool:
        """False when another process has the dispatch by now. If the journal
        does not answer it is tried again: only a later Agent process needs it."""
        try:
            identity = execution.identity or JobProcess.of(execution.process.pid)
            ours = self.journal is None or self.journal.job_started(message_id, identity.to_text())
        except Exception as error:  # noqa: BLE001 - the job runs
            LOGGER.warning("the process of dispatch %s is not in the journal (%s)", message_id, type(error).__name__)
            return True
        execution.journalled = True
        return ours

    def _spawn(self, command: Sequence[str], environment: Mapping[str, str]) -> subprocess.Popen:
        try:
            return subprocess.Popen(
                command,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=environment,
                close_fds=True,
                start_new_session=True,
            )
        except ValueError as error:  # a NUL in an argument or a variable
            raise JobNotStarted(str(error)) from error
        except OSError as error:
            # In the sandbox the program started is bubblewrap, which is the
            # Agent's; a job's missing program is its exit code and message.
            sandbox = self._isolation.available and error.errno != errno.E2BIG
            if error.errno not in _NOT_A_PROGRAM or sandbox:
                raise
            raise JobNotStarted(str(error)) from error

    def let_go(self, message_id: str) -> None:
        """End the job here; the dispatch can come back and be started again."""
        self.cancel(message_id)
        self._cancelled.discard(message_id)

    def cancel(self, message_id: str) -> None:
        execution = self._processes.get(message_id)
        if execution is not None and end_groups([execution.process]):
            raise RuntimeError("the job's process {} cannot be ended".format(execution.process.pid))
        self._cancelled.add(message_id)
        self._held.discard(message_id)
        self._processes.pop(message_id, None)
        if execution is None:
            return
        execution.collect(timeout=5)
        if execution.governance_handoff is not None:
            execution.governance_handoff.cleanup()

    def _finish(self, message_id: str, execution: _LocalProcess) -> DriverResult:
        stdout, stderr = execution.collect()
        self._processes.pop(message_id, None)
        return DriverResult(
            exit_code=execution.process.returncode,
            outputs={"stdout": stdout},
            error=stderr or None,
            governance_handoff=execution.governance_handoff,
        )
