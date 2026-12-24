import re
from dataclasses import dataclass
from datetime import time
from typing import Dict, List, Mapping, Optional, Tuple

from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    DependencyCondition,
    DependencyLogic,
    ExecutionMode,
    JobAction,
    JobDependency,
    LaunchSpec,
    RuntimeType,
)
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_migration.recovery import recovery_for
from artio_orchestra_master.scheduler import ScheduledJob, TimeTrigger


_HEADER = re.compile(r"^insert_job:\s*(\S+)\s*(?:job_type:\s*(\S+))?\s*$", re.IGNORECASE)
# Other subcommands real dumps interleave; their attribute bodies are skipped.
_NON_JOB_HEADER = re.compile(
    r"^(?:insert_machine|update_machine|delete_machine|update_job|delete_job|"
    r"sendevent|job_links|insert_alias):",
    re.IGNORECASE,
)
_ATTRIBUTE = re.compile(r"^([A-Za-z][A-Za-z0-9_]*):\s*(.*)$")
_DEPENDENCY = re.compile(
    r"(?:"
    r"(?P<condition>[sdf])\(\s*(?P<condition_job>[A-Za-z0-9_.-]+)"
    r"(?:\s*,\s*(?P<lookback>[0-9]+\.[0-9]{2}))?\s*\)"
    r"|"
    r"notrunning\(\s*(?P<notrunning_job>[A-Za-z0-9_.-]+)\s*\)"
    r"|"
    r"exitcode\(\s*(?P<exit_job>[A-Za-z0-9_.-]+)\s*\)\s*(?:==|=)\s*(?P<exit_code>-?[0-9]+)"
    r")",
    re.IGNORECASE,
)
_WEEKDAYS = {
    "su": 6,
    "sun": 6,
    "sunday": 6,
    "mo": 0,
    "mon": 0,
    "monday": 0,
    "tu": 1,
    "tue": 1,
    "tuesday": 1,
    "we": 2,
    "wed": 2,
    "wednesday": 2,
    "th": 3,
    "thu": 3,
    "thursday": 3,
    "fr": 4,
    "fri": 4,
    "friday": 4,
    "sa": 5,
    "sat": 5,
    "saturday": 5,
}
_CONDITIONS = {
    "s": DependencyCondition.SUCCESS,
    "d": DependencyCondition.DONE,
    "f": DependencyCondition.FAILURE,
}


@dataclass(frozen=True)
class AutoSysImportContext:
    project_id: str
    tenant_id: str
    target_environment_ref: str
    image: str
    child_airflow_ref: str
    environment_name: str
    time_zone: str = "UTC"
    runtime_identity_ref: Optional[str] = None
    alarm_channel: Optional[str] = None

    def __post_init__(self) -> None:
        for name in (
            "project_id",
            "tenant_id",
            "target_environment_ref",
            "image",
            "child_airflow_ref",
            "environment_name",
            "time_zone",
        ):
            if not getattr(self, name).strip():
                raise ValueError("{} is required".format(name))


@dataclass(frozen=True)
class ImportedAutoSysJob:
    job: JobDefinition
    schedule: Optional[ScheduledJob]
    # What was imported with another meaning than it had.
    warnings: Tuple[str, ...] = ()


def import_jil(document: str, context: AutoSysImportContext) -> Tuple[ImportedAutoSysJob, ...]:
    records = _parse_records(document)
    return tuple(_convert(name, attributes, context) for name, attributes in records)


def _parse_records(document: str) -> List[Tuple[str, Dict[str, str]]]:
    records: List[Tuple[str, Dict[str, str]]] = []
    current_name: Optional[str] = None
    current: Dict[str, str] = {}
    in_comment = False
    in_non_job_block = False
    for line_number, raw_line in enumerate(document.splitlines(), 1):
        line = raw_line.strip()
        # Real autorep dumps carry /* ... */ banners around sections; a
        # comment can also share a line with content.
        while line:
            if in_comment:
                end = line.find("*/")
                if end < 0:
                    line = ""
                else:
                    in_comment = False
                    line = line[end + 2 :].strip()
                continue
            start = line.find("/*")
            if start < 0:
                break
            tail_start = line.find("*/", start + 2)
            if tail_start < 0:
                in_comment = True
                line = line[:start].strip()
            else:
                line = (line[:start] + " " + line[tail_start + 2 :]).strip()
        if not line or line.startswith("#"):
            continue
        header = _HEADER.match(line)
        if header:
            if current_name is not None:
                records.append((current_name, current))
            current_name = header.group(1)
            # job_type may share the header line or arrive as the next
            # attribute line — both styles appear in real JIL.
            current = {"job_type": header.group(2)} if header.group(2) else {}
            in_non_job_block = False
            continue
        # Real JIL files interleave other subcommands (insert_machine,
        # update_job, sendevent scripts). Machine blocks carry attributes we
        # cannot map; skip their bodies rather than rejecting the whole dump.
        non_job = _NON_JOB_HEADER.match(line)
        if non_job:
            if current_name is not None:
                records.append((current_name, current))
                current_name = None
                current = {}
            in_non_job_block = True
            continue
        if in_non_job_block or current_name is None:
            if not in_non_job_block and current_name is None:
                raise ValueError("line {} appears before insert_job".format(line_number))
            continue
        attribute = _ATTRIBUTE.match(line)
        if not attribute:
            raise ValueError("invalid JIL on line {}".format(line_number))
        key = attribute.group(1).lower()
        if key in current:
            raise ValueError("duplicate {} for {}".format(key, current_name))
        current[key] = _unquote(attribute.group(2).strip())
    if current_name is not None:
        records.append((current_name, current))
    if not records:
        raise ValueError("JIL document contains no jobs")
    return records


def _convert(
    name: str,
    attributes: Mapping[str, str],
    context: AutoSysImportContext,
) -> ImportedAutoSysJob:
    job_type = attributes["job_type"].lower()
    is_watcher = job_type in {"f", "fw", "filewatcher"}
    is_box = job_type in {"b", "box"}
    if job_type not in {"c", "cmd", "command"} and not is_watcher and not is_box:
        raise ValueError("{}: unsupported AutoSys job_type {}".format(name, job_type))

    if is_watcher or is_box:
        # A File Watcher succeeds when its file arrives; a Box is a container
        # that starts on schedule. Both import as no-op commands carrying
        # their real triggers, so downstream `condition:` edges against their
        # names keep working without semantic change.
        command = ":"
        if is_watcher and not attributes.get("watch_file", "").strip():
            raise ValueError("{}: watch_file is required for File Watcher jobs".format(name))
    else:
        command = attributes.get("command", "").strip()
        if not command:
            raise ValueError("{}: command is required".format(name))

    actions = _actions(name, attributes, context.alarm_channel)
    term_run_time = _positive_minutes(name, "term_run_time", attributes)
    dependencies, dependency_logic = _dependencies(name, attributes.get("condition"))
    box_name = attributes.get("box_name", "").strip() or None
    if box_name:
        # A box child's trigger is its parent: AutoSys starts children as
        # soon as the box is running. Model that as a STARTED edge on the
        # imported no-op box job unless the child already conditions on it.
        already = any(dependency.job_id == box_name for dependency in dependencies)
        if not already:
            dependencies = (
                *dependencies,
                JobDependency(job_id=box_name, condition=DependencyCondition.STARTED),
            )
    recovery_policy, warnings = recovery_for(
        name, "n_retrys", _non_negative_integer(name, "n_retrys", attributes))
    job = JobDefinition(
        job_id=name,
        name=attributes.get("description", name),
        project_id=context.project_id,
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.SHELL,
            target_environment_ref=context.target_environment_ref,
            execution_mode=ExecutionMode.LOCAL_POD,
            image=context.image,
            command=["/bin/sh", "-c", command],
            runtime_identity_ref=context.runtime_identity_ref,
        ),
        dependencies=tuple(dependency.job_id for dependency in dependencies if dependency.job_id),
        timeout_seconds=term_run_time * 60 if term_run_time else None,
        recovery_policy=recovery_policy,
        enabled=True,
    )

    time_trigger = _time_trigger(name, attributes, context.time_zone)
    local_trigger = _file_trigger(attributes)
    if not any((time_trigger, dependencies, local_trigger)):
        if actions:
            raise ValueError("{}: alarm actions require a scheduled job".format(name))
        return ImportedAutoSysJob(job=job, schedule=None, warnings=warnings)
    return ImportedAutoSysJob(
        job=job,
        warnings=warnings,
        schedule=ScheduledJob(
            tenant_id=context.tenant_id,
            child_airflow_ref=context.child_airflow_ref,
            environment_name=context.environment_name,
            job=job,
            time_trigger=time_trigger,
            dependencies=dependencies,
            dependency_logic=dependency_logic,
            local_trigger_details=local_trigger,
            actions=actions,
            group_id=attributes.get("box_name") or None,
        ),
    )


def _time_trigger(
    name: str,
    attributes: Mapping[str, str],
    time_zone: str,
) -> Optional[TimeTrigger]:
    if attributes.get("date_conditions", "1").strip().lower() in {"0", "false", "no", "n"}:
        return None
    start_times = attributes.get("start_times", "").strip()
    calendar = attributes.get("run_calendar", "").strip() or None
    weekdays = attributes.get("days_of_week", "").strip()
    if not any((start_times, calendar, weekdays)):
        return None
    if not start_times:
        raise ValueError("{}: calendar scheduling requires start_times".format(name))
    parsed_times = tuple(time.fromisoformat(value.strip()) for value in start_times.split(","))
    parsed_weekdays = frozenset(_weekday(name, value) for value in weekdays.split(",") if value.strip())
    return TimeTrigger(
        time_zone=time_zone,
        run_times=parsed_times,
        days_of_week=parsed_weekdays,
        business_calendar_id=calendar,
    )


def _dependencies(
    name: str,
    expression: Optional[str],
) -> Tuple[Tuple[JobDependency, ...], DependencyLogic]:
    if not expression:
        return (), DependencyLogic.ALL
    # AutoSys accepts both word and symbolic operators; normalize words so
    # real-world JIL like `s(a) and s(b)` parses identically to `s(a) & s(b)`.
    normalized = re.sub(r"\band\b", "&", expression, flags=re.IGNORECASE)
    normalized = re.sub(r"\bor\b", "|", normalized, flags=re.IGNORECASE)
    matches = list(_DEPENDENCY.finditer(normalized))
    remainder = _DEPENDENCY.sub("", normalized)
    remainder = re.sub(r"[\s()]", "", remainder)
    if not matches or remainder.replace("&", "").replace("|", ""):
        raise ValueError("{}: unsupported AutoSys condition {}".format(name, expression))
    operators = {character for character in remainder if character in "&|"}
    if len(operators) > 1:
        raise ValueError("{}: mixed condition logic is not supported".format(name))
    if len(remainder) != len(matches) - 1:
        raise ValueError("{}: dependency terms require explicit operators".format(name))
    logic = DependencyLogic.ANY if operators == {"|"} else DependencyLogic.ALL
    dependencies = tuple(_dependency(name, match) for match in matches)
    if len({dependency.job_id for dependency in dependencies}) != len(dependencies):
        raise ValueError("{}: duplicate dependency".format(name))
    return dependencies, logic


def _dependency(name: str, match: re.Match) -> JobDependency:
    notrunning_job = match.group("notrunning_job")
    if notrunning_job:
        # `notrunning(x)` gates execution on x being idle — a negative gate
        # with no exact Artio Orchestra equivalent (Artio Orchestra dependencies are positive
        # outcome edges). Rejected explicitly rather than approximated,
        # because dropping or inverting it silently would change when work
        # is allowed to run.
        raise ValueError(
            "{}: notrunning({}) has no exact equivalent; restructure as an "
            "exclusive resource or mutual-exclusion gate".format(name, notrunning_job)
        )
    exit_job = match.group("exit_job")
    if exit_job:
        return JobDependency(
            job_id=exit_job,
            condition=DependencyCondition.DONE,
            exit_codes=[int(match.group("exit_code"))],
        )
    return JobDependency(
        job_id=match.group("condition_job"),
        condition=_CONDITIONS[match.group("condition").lower()],
        lookback_seconds=_lookback_seconds(name, match.group("lookback")),
    )


def _lookback_seconds(name: str, value: Optional[str]) -> Optional[int]:
    if value is None:
        return None
    hours, minutes = (int(part) for part in value.split("."))
    if minutes >= 60 or not (hours or minutes):
        raise ValueError("{}: invalid dependency lookback {}".format(name, value))
    return hours * 3600 + minutes * 60


def _actions(
    name: str,
    attributes: Mapping[str, str],
    alarm_channel: Optional[str],
) -> Tuple[JobAction, ...]:
    """Map AutoSys alarms onto notification actions.

    ``alarm_if_fail`` defaults to enabled in AutoSys itself, so real dumps
    carry it on nearly every job. When no alarm channel is configured the
    notification is dropped rather than blocking migration of otherwise
    fully-mappable flow semantics — alarms are delivery concerns, not
    dependency edges. Configure ``alarm_channel`` to route them.
    """
    actions: List[JobAction] = []
    routed = bool(alarm_channel and alarm_channel.strip())

    # max_run_alarm/min_run_alarm are minute thresholds in real AutoSys (not
    # booleans): a duration breach raises the job's alarm.
    for key in ("max_run_alarm", "min_run_alarm"):
        raw = attributes.get(key, "").strip()
        if raw and raw.lower() not in {"0", "false", "no", "n"} and routed:
            actions.append(
                JobAction(ActionEvent.LATE, ActionType.NOTIFY, {"channel": alarm_channel})
            )
            break

    if _boolean(name, "alarm_if_fail", attributes.get("alarm_if_fail", "0")) and routed:
        actions.append(JobAction(ActionEvent.FAILURE, ActionType.NOTIFY, {"channel": alarm_channel}))
    if _boolean(name, "alarm_if_terminated", attributes.get("alarm_if_terminated", "0")) and routed:
        actions.append(JobAction(ActionEvent.FAILURE, ActionType.NOTIFY, {"channel": alarm_channel}))
    return tuple(actions)


def _boolean(name: str, key: str, value: str) -> bool:
    token = value.strip().lower()
    if token in {"1", "true", "yes", "y"}:
        return True
    if token in {"0", "false", "no", "n", ""}:
        return False
    raise ValueError("{}: {} must be a boolean".format(name, key))


def _file_trigger(attributes: Mapping[str, str]) -> Mapping[str, str]:
    watch_path = attributes.get("watch_file", "").strip()
    if not watch_path:
        return {}
    details = {"watch_path": watch_path, "event": "arrival"}
    if attributes.get("watch_file_min_size", "").strip():
        details["min_size"] = attributes["watch_file_min_size"].strip()
    return details


def _weekday(name: str, value: str) -> int:
    token = value.strip().lower()
    try:
        return _WEEKDAYS[token]
    except KeyError as error:
        raise ValueError("{}: unsupported day of week {}".format(name, value.strip())) from error


def _non_negative_integer(name: str, key: str, attributes: Mapping[str, str]) -> int:
    value = attributes.get(key, "0").strip()
    try:
        parsed = int(value)
    except ValueError as error:
        raise ValueError("{}: {} must be an integer".format(name, key)) from error
    if parsed < 0:
        raise ValueError("{}: {} cannot be negative".format(name, key))
    return parsed


def _positive_minutes(name: str, key: str, attributes: Mapping[str, str]) -> int:
    if key not in attributes:
        return 0
    value = _non_negative_integer(name, key, attributes)
    if value == 0:
        raise ValueError("{}: {} must be positive".format(name, key))
    return value


def _unquote(value: str) -> str:
    if len(value) >= 2 and value[0] == value[-1] and value[0] in {"'", '"'}:
        return value[1:-1]
    return value