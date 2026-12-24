import json
from dataclasses import dataclass, field
from datetime import datetime, time
from typing import List, Mapping, Optional, Tuple

from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    DependencyCondition,
    DependencyLogic,
    ExecutionMode,
    JobAction,
    JobDependency,
    LaunchSpec,
    RuntimeResources,
    RuntimeType,
)
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_migration.recovery import recovery_for
from artio_orchestra_master.scheduler import EventTrigger, ScheduledJob, TimeTrigger


_WEEKDAYS = {
    "SUN": 6,
    "MON": 0,
    "TUE": 1,
    "WED": 2,
    "THU": 3,
    "FRI": 4,
    "SAT": 5,
}
_MONTHS = {
    "JAN": 1,
    "FEB": 2,
    "MAR": 3,
    "APR": 4,
    "MAY": 5,
    "JUN": 6,
    "JUL": 7,
    "AUG": 8,
    "SEP": 9,
    "OCT": 10,
    "NOV": 11,
    "DEC": 12,
}
_DEPENDENCY_CONDITIONS = {
    "SUCCESS": DependencyCondition.SUCCESS,
    "FAILURE": DependencyCondition.FAILURE,
    "DONE": DependencyCondition.DONE,
    "STARTED": DependencyCondition.STARTED,
}
_ACTION_EVENTS = {
    "SUCCESS": ActionEvent.SUCCESS,
    "FAILURE": ActionEvent.FAILURE,
    "LATE": ActionEvent.LATE,
    "SLA_BREACH": ActionEvent.SLA_BREACH,
}


@dataclass(frozen=True)
class TidalEnvironmentBinding:
    target_environment_ref: str
    image: str
    runtime_identity_ref: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.target_environment_ref.strip() or not self.image.strip():
            raise ValueError("target_environment_ref and image are required")


@dataclass(frozen=True)
class TidalImportContext:
    project_id: str
    tenant_id: str
    child_airflow_ref: str
    environment_name: str
    default_binding: TidalEnvironmentBinding
    agents: Mapping[str, TidalEnvironmentBinding] = field(default_factory=dict)
    agent_lists: Mapping[str, TidalEnvironmentBinding] = field(default_factory=dict)
    time_zone: str = "UTC"

    def __post_init__(self) -> None:
        for name in ("project_id", "tenant_id", "child_airflow_ref", "environment_name", "time_zone"):
            if not getattr(self, name).strip():
                raise ValueError("{} is required".format(name))


@dataclass(frozen=True)
class ImportedTidalJob:
    job: JobDefinition
    schedule: Optional[ScheduledJob]
    # What was imported with another meaning than it had.
    warnings: Tuple[str, ...] = ()


def import_tidal_json(
    document: str,
    context: TidalImportContext,
) -> Tuple[ImportedTidalJob, ...]:
    try:
        payload = json.loads(document)
    except json.JSONDecodeError as error:
        raise ValueError("invalid Tidal JSON: {}".format(error.msg)) from error
    root = _mapping("export", payload)
    groups = _object_list("export", "groups", root.get("groups", []))
    top_jobs = _object_list("export", "jobs", root.get("jobs", []))
    records: List[ImportedTidalJob] = []
    job_ids = set()
    for group in groups:
        group_name = _required_text("group", "name", group.get("name"))
        for definition in _object_list(group_name, "jobs", group.get("jobs", [])):
            records.append(_unique_convert(definition, group_name, context, job_ids))
    for definition in top_jobs:
        records.append(_unique_convert(definition, None, context, job_ids))
    if not records:
        raise ValueError("Tidal export contains no jobs")
    return tuple(records)


def _unique_convert(
    definition: Mapping[str, object],
    group_name: Optional[str],
    context: TidalImportContext,
    job_ids: set,
) -> ImportedTidalJob:
    job_id = _required_text("job", "id", definition.get("id"))
    if job_id in job_ids:
        raise ValueError("duplicate Tidal job id: {}".format(job_id))
    job_ids.add(job_id)
    return _convert(job_id, definition, group_name, context)


def _convert(
    job_id: str,
    definition: Mapping[str, object],
    group_name: Optional[str],
    context: TidalImportContext,
) -> ImportedTidalJob:
    job_type = _text(definition.get("type")).lower()
    if job_type != "command":
        raise ValueError("{}: unsupported Tidal job type {}".format(job_id, job_type or "<missing>"))
    command = _required_text(job_id, "command", definition.get("command"))
    binding = _binding(job_id, definition, context)
    dependencies, local_trigger, event_trigger = _dependencies(
        job_id,
        definition.get("dependencies"),
    )
    time_trigger = _time_trigger(job_id, definition.get("calendar"), context.time_zone)
    earliest_start, latest_start, must_complete_by = _guards(
        job_id,
        definition.get("time_dependency"),
    )
    actions = _actions(job_id, definition.get("events"), definition.get("actions"))
    dependency_logic = _dependency_logic(job_id, definition.get("dependency_logic"))

    recovery_policy, warnings = recovery_for(
        job_id, "retries", _integer(job_id, "retries", definition.get("retries"), default=0))
    job = JobDefinition(
        job_id=job_id,
        name=_text(definition.get("name")) or job_id,
        project_id=context.project_id,
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.SHELL,
            target_environment_ref=binding.target_environment_ref,
            execution_mode=ExecutionMode.LOCAL_POD,
            image=binding.image,
            command=["/bin/sh", "-c", command],
            runtime_identity_ref=binding.runtime_identity_ref,
        ),
        dependencies=tuple(item.job_id for item in dependencies if item.job_id),
        recovery_policy=recovery_policy,
        timeout_seconds=_optional_positive_integer(job_id, "timeout_seconds", definition.get("timeout_seconds")),
        enabled=_boolean(job_id, "enabled", definition.get("enabled"), default=True),
    )
    has_trigger = any((time_trigger, dependencies, local_trigger, event_trigger))
    if not has_trigger:
        if actions or any((earliest_start, latest_start, must_complete_by)):
            raise ValueError("{}: actions and time guards require an imported trigger".format(job_id))
        return ImportedTidalJob(job=job, schedule=None, warnings=warnings)
    return ImportedTidalJob(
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
            event_trigger=event_trigger,
            local_trigger_details=local_trigger,
            actions=actions,
            group_id=group_name,
            earliest_start=earliest_start,
            latest_start=latest_start,
            must_complete_by=must_complete_by,
        ),
    )


def _binding(
    job_id: str,
    definition: Mapping[str, object],
    context: TidalImportContext,
) -> TidalEnvironmentBinding:
    agent = _text(definition.get("agent"))
    agent_list = _text(definition.get("agent_list"))
    if agent and agent_list:
        raise ValueError("{}: specify either agent or agent_list".format(job_id))
    if agent:
        try:
            return context.agents[agent]
        except KeyError as error:
            raise ValueError("{}: unknown agent {}".format(job_id, agent)) from error
    if agent_list:
        try:
            return context.agent_lists[agent_list]
        except KeyError as error:
            raise ValueError("{}: unknown agent_list {}".format(job_id, agent_list)) from error
    return context.default_binding


def _time_trigger(job_id: str, value: object, time_zone: str) -> Optional[TimeTrigger]:
    if value is None:
        return None
    calendar = _mapping(job_id, value, "calendar")
    run_times = _string_list(job_id, "calendar.run_times", calendar.get("run_times", []))
    calendar_id = _text(calendar.get("calendar_id")) or None
    weekdays = _string_list(job_id, "calendar.weekdays", calendar.get("weekdays", []))
    months = _string_list(job_id, "calendar.months", calendar.get("months", []))
    if not run_times:
        raise ValueError("{}: calendar requires run_times".format(job_id))
    return TimeTrigger(
        time_zone=time_zone,
        run_times=tuple(_clock(job_id, item) for item in run_times),
        days_of_week=frozenset(_enum(job_id, "weekday", item, _WEEKDAYS) for item in weekdays),
        months=frozenset(_enum(job_id, "month", item, _MONTHS) for item in months),
        business_calendar_id=calendar_id,
    )


def _dependencies(
    job_id: str,
    value: object,
) -> Tuple[Tuple[JobDependency, ...], Mapping[str, str], Optional[EventTrigger]]:
    job_dependencies = []
    file_trigger = {}
    event_trigger = None
    for item in _object_list(job_id, "dependencies", value or []):
        dependency_type = _required_text(job_id, "dependency.type", item.get("type")).lower()
        if dependency_type == "job":
            upstream = _required_text(job_id, "dependency.job_id", item.get("job_id"))
            condition_name = _text(item.get("condition")).upper() or "SUCCESS"
            try:
                condition = _DEPENDENCY_CONDITIONS[condition_name]
            except KeyError as error:
                raise ValueError("{}: unsupported job dependency condition {}".format(job_id, condition_name)) from error
            job_dependencies.append(JobDependency(job_id=upstream, condition=condition))
        elif dependency_type == "file":
            if file_trigger:
                raise ValueError("{}: only one file dependency is supported".format(job_id))
            file_trigger = _file_dependency(job_id, item)
        elif dependency_type in {"variable", "event"}:
            if event_trigger is not None:
                raise ValueError("{}: only one variable or event dependency is supported".format(job_id))
            key = _required_text(job_id, "dependency.name", item.get("name"))
            event_trigger = EventTrigger(
                "variable:{}".format(key) if dependency_type == "variable" else key
            )
        else:
            raise ValueError("{}: unsupported dependency type {}".format(job_id, dependency_type))
    upstream_ids = [item.job_id for item in job_dependencies]
    if len(upstream_ids) != len(set(upstream_ids)):
        raise ValueError("{}: duplicate job dependency".format(job_id))
    return tuple(job_dependencies), file_trigger, event_trigger


def _file_dependency(job_id: str, item: Mapping[str, object]) -> Mapping[str, str]:
    details = {
        "watch_path": _required_text(job_id, "dependency.path", item.get("path")),
        "event": _text(item.get("event")) or "arrival",
    }
    for source, target in (
        ("pattern", "file_pattern"),
        ("min_size", "min_size"),
        ("stable_for", "stable_for"),
        ("timeout", "timeout"),
    ):
        if item.get(source) is not None:
            details[target] = str(item[source])
    if details["event"] not in {"arrival", "modify", "delete"}:
        raise ValueError("{}: unsupported file dependency event {}".format(job_id, details["event"]))
    return details


def _guards(
    job_id: str,
    value: object,
) -> Tuple[Optional[datetime], Optional[datetime], Optional[datetime]]:
    if value is None:
        return None, None, None
    guard = _mapping(job_id, value, "time_dependency")
    return tuple(
        _timestamp(job_id, field_name, guard.get(field_name))
        for field_name in ("earliest_start", "latest_start", "must_complete_by")
    )


def _actions(job_id: str, events_value: object, actions_value: object) -> Tuple[JobAction, ...]:
    actions = []
    output_events = _string_list(job_id, "events", events_value or [])
    if len(output_events) != len(set(output_events)):
        raise ValueError("{}: duplicate output event".format(job_id))
    actions.extend(
        JobAction(ActionEvent.SUCCESS, ActionType.SET_SIGNAL, {"signal": event})
        for event in output_events
    )
    for item in _object_list(job_id, "actions", actions_value or []):
        event_name = _required_text(job_id, "action.on", item.get("on")).upper()
        try:
            event = _ACTION_EVENTS[event_name]
        except KeyError as error:
            raise ValueError("{}: unsupported action event {}".format(job_id, event_name)) from error
        action_type = _required_text(job_id, "action.type", item.get("type")).lower()
        if action_type == "notify":
            channel = _required_text(job_id, "action.channel", item.get("channel"))
            actions.append(JobAction(event, ActionType.NOTIFY, {"channel": channel}))
        elif action_type == "rerun":
            actions.append(JobAction(event, ActionType.RERUN))
        elif action_type == "set_signal":
            signal = _required_text(job_id, "action.signal", item.get("signal"))
            actions.append(JobAction(event, ActionType.SET_SIGNAL, {"signal": signal}))
        else:
            raise ValueError("{}: unsupported action type {}".format(job_id, action_type))
    return tuple(actions)


def _dependency_logic(job_id: str, value: object) -> DependencyLogic:
    logic = _text(value).upper() or "ALL"
    try:
        return DependencyLogic(logic)
    except ValueError as error:
        raise ValueError("{}: dependency_logic must be ALL or ANY".format(job_id)) from error


def _timestamp(job_id: str, field_name: str, value: object) -> Optional[datetime]:
    if value is None or value == "":
        return None
    if not isinstance(value, str):
        raise ValueError("{}: {} must be an ISO timestamp".format(job_id, field_name))
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError as error:
        raise ValueError("{}: {} must be an ISO timestamp".format(job_id, field_name)) from error
    if parsed.tzinfo is None:
        raise ValueError("{}: {} must include a time zone".format(job_id, field_name))
    return parsed


def _clock(job_id: str, value: str) -> time:
    try:
        return time.fromisoformat(value)
    except ValueError as error:
        raise ValueError("{}: invalid run time {}".format(job_id, value)) from error


def _enum(job_id: str, label: str, value: str, choices: Mapping[str, int]) -> int:
    try:
        return choices[value.upper()]
    except KeyError as error:
        raise ValueError("{}: unsupported {} {}".format(job_id, label, value)) from error


def _integer(job_id: str, field_name: str, value: object, default: int) -> int:
    if value is None or value == "":
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError) as error:
        raise ValueError("{}: {} must be an integer".format(job_id, field_name)) from error
    if parsed < 0:
        raise ValueError("{}: {} cannot be negative".format(job_id, field_name))
    return parsed


def _optional_positive_integer(job_id: str, field_name: str, value: object) -> Optional[int]:
    if value is None or value == "":
        return None
    parsed = _integer(job_id, field_name, value, default=0)
    if parsed < 1:
        raise ValueError("{}: {} must be positive".format(job_id, field_name))
    return parsed


def _boolean(job_id: str, field_name: str, value: object, default: bool) -> bool:
    if value is None:
        return default
    if not isinstance(value, bool):
        raise ValueError("{}: {} must be a boolean".format(job_id, field_name))
    return value


def _mapping(name: str, value: object, field_name: Optional[str] = None) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise ValueError("{}: {} must be an object".format(name, field_name or "document"))
    return value


def _object_list(name: str, field_name: str, value: object) -> List[Mapping[str, object]]:
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise ValueError("{}: {} must be a list of objects".format(name, field_name))
    return value


def _string_list(name: str, field_name: str, value: object) -> List[str]:
    if not isinstance(value, list) or any(not isinstance(item, str) or not item.strip() for item in value):
        raise ValueError("{}: {} must be a list of non-empty strings".format(name, field_name))
    return [item.strip() for item in value]


def _required_text(name: str, field_name: str, value: object) -> str:
    text = _text(value)
    if not text:
        raise ValueError("{}: {} is required".format(name, field_name))
    return text


def _text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""

_TES_NAMESPACE = "http://www.tidalsoftware.com/client/tesservlet"
# TES job type codes from the Cisco TWA REST API reference (type 1 = group,
# 2 = command); service-job types (SAP, Oracle, web-service, ...) carry
# adapter-specific payloads with no exact Artio Orchestra equivalent.
_COMMAND_JOB_TYPE = "2"


def import_tidal_xml(
    document: str,
    context: TidalImportContext,
) -> Tuple[ImportedTidalJob, ...]:
    """Import Tidal definitions from the documented TES servlet XML.

    This is the format Transporter exports and the TWA REST API speaks
    (`tes:` namespace inside an Atom entry). Only fields with an exact Artio Orchestra
    equivalent map; dependencies and calendars live in separate Tidal
    objects, so a job-element dump imports as schedules without edges — the
    export must be paired with JobDependency/Calendar dumps for full graphs.
    """
    import xml.etree.ElementTree as ET

    try:
        root = ET.fromstring(document)  # nosec B314 -- by design: an offline import of the operator's own Tidal export; stdlib ElementTree resolves no external entities
    except ET.ParseError as error:
        raise ValueError("invalid Tidal XML: {}".format(error)) from error

    tes = "{{{}}}".format(_TES_NAMESPACE)
    job_elements = list(root.iter("{}job".format(tes)))
    if not job_elements:
        raise ValueError("Tidal XML contains no job definitions")
    return tuple(
        _convert_tes_element(element, tes, context) for element in job_elements
    )


def _tes_text(element, tag: str) -> str:
    found = element.find("{}{}".format("{%s}" % _TES_NAMESPACE, tag))
    if found is None or found.text is None:
        return ""
    return found.text.strip()


def _convert_tes_element(element, tes_prefix: str, context: TidalImportContext) -> ImportedTidalJob:
    name = _tes_text(element, "name")
    if not name:
        raise ValueError("Tidal XML job element is missing name")
    job_type = _tes_text(element, "type")
    if job_type != _COMMAND_JOB_TYPE:
        raise ValueError(
            "{}: unsupported Tidal XML job type {} (only command jobs map)".format(
                name, job_type or "<missing>"
            )
        )
    command = _tes_text(element, "command")
    if not command:
        raise ValueError("{}: command is required".format(name))

    parent_name = _tes_text(element, "parentname")
    group_name = parent_name or None

    repeat_interval = _tes_text(element, "repeatinterval")
    cyclic_trigger = None
    if repeat_interval.isdigit() and int(repeat_interval) > 0:
        interval = int(repeat_interval)
        if interval <= 59 and 60 % interval == 0:
            cron = "*/{} * * * *".format(interval)
        elif interval % 60 == 0 and 24 % (interval // 60) == 0:
            cron = "0 */{} * * *".format(interval // 60)
        else:
            raise ValueError(
                "{}: repeat interval {} minutes has no exact cron step".format(name, interval)
            )
        from artio_orchestra_master.scheduler import TimeTrigger

        cyclic_trigger = TimeTrigger(time_zone=context.time_zone, cron=cron)

    timeout_raw = _tes_text(element, "durationmaximum")
    timeout_seconds = int(timeout_raw) * 60 if timeout_raw.isdigit() else None

    concurrency_raw = _tes_text(element, "concurrency")
    max_concurrent = int(concurrency_raw) if concurrency_raw.isdigit() else None

    binding = context.default_binding
    agent_ref = _tes_text(element, "agentid")
    if agent_ref and agent_ref in context.agent_lists:
        binding = context.agent_lists[agent_ref]

    job = JobDefinition(
        job_id=name,
        name=_tes_text(element, "description") or name,
        project_id=context.project_id,
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.SHELL,
            target_environment_ref=binding.target_environment_ref,
            execution_mode=ExecutionMode.LOCAL_POD,
            image=binding.image,
            resources=RuntimeResources(max_concurrent=max_concurrent),
            command=["/bin/sh", "-c", command],
            runtime_identity_ref=binding.runtime_identity_ref,
        ),
        enabled=_tes_text(element, "active").upper() != "N",
        timeout_seconds=timeout_seconds,
    )

    if cyclic_trigger is None:
        # A bare job element carries no trigger object; without one the job
        # imports as an unscheduled manual definition like its JSON sibling.
        return ImportedTidalJob(job=job, schedule=None)
    return ImportedTidalJob(
        job=job,
        schedule=ScheduledJob(
            tenant_id=context.tenant_id,
            child_airflow_ref=context.child_airflow_ref,
            environment_name=context.environment_name,
            job=job,
            time_trigger=cyclic_trigger,
            group_id=group_name,
        ),
    )
