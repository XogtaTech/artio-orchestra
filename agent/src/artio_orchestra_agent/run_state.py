"""What an artio-run job says about itself when its data committed and
something after it did not.

artio-run separates a run into its data, its checkpoint and its evidence, and
exits 3 when the rows are in the destination and one of the others is still
to be done. Exit 1 is a failure; exit 3 is not, and the difference is the one
an orchestrator must not get wrong: retrying a run whose rows committed sends
them a second time.

Exit 3 means this only for a job that speaks artio-run's contract. A shell
script that happens to exit 3 has failed. So the Agent takes exit 3 as
COMMITTED_PENDING when either

* the dispatch is governed (``artio_orchestra_governance``): the governance
  handoff is artio-run's evidence contract, and exit 3 is part of it; or
* the job's stderr carries artio-run's own report of a committed run
  (``run committed: <run id>`` ... ``state: <run dir>/run-state.json``),
  which it prints on exit 3 and on nothing else.

The report names the run's ``run-state.json``. When the Agent can read it,
what is pending (checkpoint, evidence, archive), whether the rows must not be
resent, and artio-run's own guidance go out with the outcome, so the console
shows them without anyone opening the run directory.

The file is taken only when it is this execution's: its ``run_id`` is the run
the job's report names, it sits in that run's own directory (its ``run_dir``,
reached without a symbolic link), and it was written after this execution
started. For a governed dispatch the evidence bundle, which carries the
dispatch's own context, must name the same run. A state file from an earlier
run, another run's directory or another dispatch is ignored, with the reason,
and the outcome says the state is unavailable rather than borrowing it.
"""

import json
import os
import re
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional, Tuple

#: artio-run's exit code for "the rows committed; something after them is
#: pending". Distinct from 1 so that nothing acting on exit codes retries it.
COMMITTED_PENDING_EXIT_CODE = 3

#: The extra-attributes key the run state travels under.
RUN_STATE_KEY = "artio_orchestra_run_state"
RUN_STATE_SCHEMA_VERSION = "1.0.0"

#: run-state.json is a few hundred bytes; anything this large is not one.
MAXIMUM_STATE_BYTES = 256 * 1024

#: Filesystem timestamps can be coarser than the clock that stamped the start.
_MODIFIED_TOLERANCE_SECONDS = 2.0

# artio-run's report (cmd/artio-run/main.go, reportCommitted). The header is
# the first line of the report, the state line its last.
# Whatever runs it can put a time or a name before each of its lines.
_COMMITTED = re.compile(r"^(?:.*\s)?run committed: (?P<run_id>\S+)", re.MULTILINE)
_FINISHED = re.compile(r"^(?:.*\s)?run finished its data: (?P<run_id>\S+)", re.MULTILINE)
# artio-run's first line on stdout (internal/runner/runner.go, and
# internal/reverse/run.go for a reverse run): the run has a directory, and may
# go on to commit.
_STARTED = re.compile(
    r"^.*?artio-run: (?:reverse )?run (?P<run_id>\S+) started \u2014 (?P<run_dir>.+?)\s*$", re.MULTILINE)
_STATE = re.compile(r"^.*?\sstate: (?P<path>\S.*run-state\.json)\s*$", re.MULTILINE)

#: What the Agent puts where it cut a job's output (``drivers``). What was cut
#: out can have named a run.
OUTPUT_CUT = "...[artio-orchestra: output truncated at"

# What is carried from run-state.json, and nothing else from it.
_TEXT_FIELDS = (
    "run_id", "contract", "run_dir", "data", "checkpoint", "checkpoint_error",
    "evidence", "evidence_error", "archive_error", "guidance", "updated_at",
)
_MAXIMUM_TEXT = 4096

_EARLIER_ATTEMPT = (
    "An earlier attempt at this run was started, and how it ended is not known: its rows may be in the "
    "destination, whatever the last attempt says of its own. Look there. If they are not, start the job again "
    "on purpose: Run now, with the parameters this run had."
)
_REPEATABLE = (
    "An earlier attempt at this run was started, and how it ended is not known. The job is declared "
    "repeatable, so it may be run again."
)


class CommittedReport:
    """artio-run's account of a committed run, read from its stderr."""

    def __init__(self, run_id: str, rows_committed: bool, state_path: Optional[str]) -> None:
        self.run_id = run_id
        self.rows_committed = rows_committed
        self.state_path = state_path


def committed_report(stderr: Optional[str]) -> Optional[CommittedReport]:
    """The committed-run report in a job's stderr, if it printed one."""
    if not stderr:
        return None
    headers = [
        (match.start(), match.group("run_id"), True) for match in _COMMITTED.finditer(stderr)
    ] + [
        (match.start(), match.group("run_id"), False) for match in _FINISHED.finditer(stderr)
    ]
    if not headers:
        return None
    _, run_id, rows_committed = max(headers)
    states = _STATE.findall(stderr)
    return CommittedReport(run_id, rows_committed, states[-1].strip() if states else None)


def started_report(stdout: Optional[str]) -> Optional[CommittedReport]:
    """The run a job's stdout says artio-run started, the last if there are
    several. Whether its rows committed is for its run-state.json to say;
    until that is read they may have."""
    return (_started_reports(stdout) or [None])[-1]


def _started_reports(stdout: Optional[str]) -> List[CommittedReport]:
    return [
        CommittedReport(run.group("run_id"), True, os.path.join(run.group("run_dir"), "run-state.json"))
        for run in _STARTED.finditer(stdout or "")
    ]


def without_evidence(
    exit_code: int,
    stdout: Optional[str],
    stderr: Optional[str],
    started_at: Optional[datetime],
    reason: str,
) -> Tuple[bool, Dict[str, Any]]:
    """How a governed job that left no evidence Orchestra can take has ended:
    whether it is committed-pending (else it failed), and the run state that
    says why.

    Its work is done when it exited 0, or 3, or its run-state.json says the
    data committed. Otherwise it failed. ``rows_must_not_be_resent`` is then
    what the Master retries by, and is false only where nothing can have
    committed: every artio-run run it started says so in its run-state.json.
    Of a job that names no run nothing is known: it may be one of the
    customer's own that loads rows without artio-run.
    """
    report = committed_report(stderr) or started_report(stdout)
    state = run_state(report, started_at)
    if exit_code in (0, COMMITTED_PENDING_EXIT_CODE) or state.get("data") in ("committed", "nothing_to_commit"):
        committed = True
        state.setdefault("rows_must_not_be_resent", True)
    else:
        committed = False
        state["rows_must_not_be_resent"] = not _nothing_committed(stdout, report, started_at)
    state["evidence"] = "failed"
    state["evidence_error"] = reason[:_MAXIMUM_TEXT]
    state["bundle_received"] = False
    outstanding = state.get("pending", [])
    state["pending"] = [*outstanding, *(["evidence"] if "evidence" not in outstanding else [])] if committed else []
    return committed, state


def failed_run(
    interrupted: bool,
    stdout: Optional[str],
    stderr: Optional[str],
    started_at: Optional[datetime],
) -> Tuple[Dict[str, Any], bool]:
    """The run state of a job that failed and whose evidence is taken as it
    is: what its run-state.json says, and by the rule of ``without_evidence``
    whether its rows must not be resent. With it, whether its bundle may still
    say that nothing was committed: it may for a job that ended by itself,
    named no run, and whose output is whole."""
    report = committed_report(stderr) or started_report(stdout)
    state = run_state(report, started_at)
    state["rows_must_not_be_resent"] = not _nothing_committed(stdout, report, started_at)
    state["pending"] = []
    return state, not (interrupted or report is not None or OUTPUT_CUT in (stdout or ""))


def _nothing_committed(
    stdout: Optional[str], report: Optional[CommittedReport], started_at: Optional[datetime]
) -> bool:
    """Proof that a failed job committed nothing: it can start several
    artio-run runs, and every one of them must say so."""
    if OUTPUT_CUT in (stdout or ""):
        return False
    reports = _started_reports(stdout) + ([report] if report is not None else [])
    return bool(reports) and all(
        run_state(each, started_at).get("data") == "not_committed" for each in reports)


def after_an_earlier_attempt(state: Mapping[str, Any], guidance: str = "") -> Dict[str, Any]:
    """A failed run's state when an earlier attempt at it was started and
    nobody knows how that one ended. What this attempt's own run-state.json
    says, and its guidance, are about this attempt only."""
    guidance = guidance or (_REPEATABLE if state.get("repeatable") is True else _EARLIER_ATTEMPT)
    return {**state, "rows_must_not_be_resent": True, "guidance": guidance}


def run_state(
    report: Optional[CommittedReport], started_at: Optional[datetime] = None
) -> Dict[str, Any]:
    """The run state to report: run-state.json as artio-run left it, when it
    can be read and belongs to this execution, and what the report itself
    said when it cannot.

    ``started_at`` is when this execution started; a state file last written
    before it is an earlier run's.

    Never raises: the run state explains a committed run, and a run whose
    state file has gone is still a run whose rows committed.
    """
    state: Dict[str, Any] = {"schema_version": RUN_STATE_SCHEMA_VERSION, "source": "artio-run"}
    if report is not None:
        state["native_run_id"] = report.run_id
        state["rows_must_not_be_resent"] = report.rows_committed
    if report is None or report.state_path is None:
        state["state_unavailable"] = "the job did not name its run-state.json"
        state["pending"] = []
        return state
    try:
        recorded = _read_state(Path(report.state_path), report.run_id, started_at)
    except (OSError, ValueError) as error:
        state["state_unavailable"] = "{}: {}".format(report.state_path, error)
        state["pending"] = []
        return state
    for name in _TEXT_FIELDS:
        value = recorded.get(name)
        if isinstance(value, str) and value:
            state[name] = value[:_MAXIMUM_TEXT]
    if isinstance(recorded.get("rows_must_not_be_resent"), bool):
        state["rows_must_not_be_resent"] = recorded["rows_must_not_be_resent"]
    if "run_id" in state:
        state["native_run_id"] = state.pop("run_id")
    state["state_path"] = report.state_path
    state["pending"] = pending(state)
    return state


def pending(state: Mapping[str, Any]) -> List[str]:
    """What is outstanding after the data committed: artio-run's own rule
    (RunState.Pending)."""
    out = []
    if state.get("checkpoint") == "pending":
        out.append("checkpoint")
    if state.get("evidence") in ("pending", "failed"):
        out.append("evidence")
    if state.get("archive_error"):
        out.append("archive")
    return out


def _read_state(
    path: Path, run_id: str, started_at: Optional[datetime] = None
) -> Mapping[str, Any]:
    if path.name != "run-state.json":
        raise ValueError("not a run-state.json")
    absolute = os.path.abspath(path)
    if os.path.realpath(absolute) != absolute:
        raise ValueError("reached through a symbolic link; only the run's own directory is read")
    if not path.is_file():
        raise ValueError("not a file")
    with path.open("rb") as stream:
        modified = os.fstat(stream.fileno()).st_mtime
        data = stream.read(MAXIMUM_STATE_BYTES + 1)
    if len(data) > MAXIMUM_STATE_BYTES:
        raise ValueError("larger than a run state")
    document = json.loads(data.decode("utf-8"))
    if not isinstance(document, dict):
        raise ValueError("not a JSON object")
    recorded_run = document.get("run_id")
    if recorded_run != run_id:
        raise ValueError("records run {!r}, not this run's {!r}".format(recorded_run, run_id))
    run_dir = document.get("run_dir")
    if not isinstance(run_dir, str) or not run_dir or os.path.abspath(run_dir) != os.path.dirname(absolute):
        raise ValueError("is not in its run's own directory ({!r})".format(run_dir))
    if started_at is not None and modified < started_at.timestamp() - _MODIFIED_TOLERANCE_SECONDS:
        raise ValueError("was last written before this execution started; it is an earlier run's")
    return document
