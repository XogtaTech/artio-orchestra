import json
from dataclasses import dataclass, field
from datetime import time
from typing import List, Mapping, Optional, Tuple

from artio_orchestra_core import (
    ActionEvent,
    ActionType,
    DependencyCondition,
    ExecutionMode,
    JobAction,
    JobDependency,
    LaunchSpec,
    LockMode,
    RuntimeResources,
    RuntimeType,
)
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_migration.recovery import recovery_for
from artio_orchestra_master.scheduler import ResourceRequirement, ScheduledJob, TimeTrigger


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
_ACTION_EVENTS = {
    "ENDEDOK": ActionEvent.SUCCESS,
    "OK": ActionEvent.SUCCESS,
    "SUCCESS": ActionEvent.SUCCESS,
    "ENDEDNOTOK": ActionEvent.FAILURE,
    "NOTOK": ActionEvent.FAILURE,
    "FAILURE": ActionEvent.FAILURE,
    "LATE": ActionEvent.LATE,
}
_FOLDER_FIELDS = {
    "Type",
    "ControlmServer",
    "OrderMethod",
    "SiteStandard",
    "Description",
    "Application",
    "SubApplication",
    "RunAs",
    "When",
    "Defaults",
    "Comment",
}


@dataclass(frozen=True)
class ControlMEnvironmentBinding:
    target_environment_ref: str
    image: str
    runtime_identity_ref: Optional[str] = None

    def __post_init__(self) -> None:
        if not self.target_environment_ref.strip() or not self.image.strip():
            raise ValueError("target_environment_ref and image are required")


@dataclass(frozen=True)
class ControlMImportContext:
    project_id: str
    tenant_id: str
    child_airflow_ref: str
    environment_name: str
    default_binding: ControlMEnvironmentBinding
    connection_profiles: Mapping[str, ControlMEnvironmentBinding] = field(default_factory=dict)
    time_zone: str = "UTC"

    def __post_init__(self) -> None:
        for name in ("project_id", "tenant_id", "child_airflow_ref", "environment_name", "time_zone"):
            if not getattr(self, name).strip():
                raise ValueError("{} is required".format(name))


@dataclass(frozen=True)
class ImportedControlMJob:
    job: JobDefinition
    schedule: Optional[ScheduledJob]
    # What was imported with another meaning than it had.
    warnings: Tuple[str, ...] = ()


def import_controlm_json(
    document: str,
    context: ControlMImportContext,
) -> Tuple[ImportedControlMJob, ...]:
    try:
        payload = json.loads(document)
    except json.JSONDecodeError as error:
        raise ValueError("invalid Control-M JSON: {}".format(error.msg)) from error
    if not isinstance(payload, dict):
        raise ValueError("Control-M export must be a JSON object")
    defaults = _mapping("export", "Defaults", payload.get("Defaults", {}))
    # Defaults.Job scopes defaults to Job: records specifically — the shape
    # official Control-M Automation API exports use.
    job_defaults = defaults.get("Job")
    if isinstance(job_defaults, dict):
        defaults = {**defaults, **job_defaults}
    definitions = []
    flow_edges: List[Tuple[str, str]] = []
    job_ids = set()

    def walk(
        container_name: str,
        container: Mapping[str, object],
        inherited: Mapping[str, object],
    ) -> None:
        container_defaults = _mapping(container_name, "Defaults", container.get("Defaults", {}))
        scoped = container_defaults.get("Job")
        if isinstance(scoped, dict):
            container_defaults = {**container_defaults, **scoped}
        merged_inherited = {**inherited, **container_defaults}
        for job_name, job_definition in container.items():
            if job_name in _FOLDER_FIELDS:
                continue
            if not isinstance(job_definition, dict):
                # Folders carry arbitrary scalar metadata (CreatedBy, notes);
                # tolerate and ignore it rather than rejecting the export.
                continue
            record_type = str(job_definition.get("Type", ""))
            if record_type == "Flow":
                flow_edges.extend(
                    _flow_edges(container_name, job_name, job_definition, container)
                )
                continue
            if record_type in {"Folder", "SmartFolder", "SubFolder"}:
                walk(job_name, job_definition, merged_inherited)
                continue
            if not record_type.startswith("Job:"):
                raise ValueError(
                    "{}: unsupported Control-M Type {}".format(job_name, record_type or "<missing>")
                )
            if job_name in job_ids:
                raise ValueError("duplicate Control-M job name: {}".format(job_name))
            job_ids.add(job_name)
            definitions.append((job_name, {**merged_inherited, **job_definition}, container_name))

    for name, definition in payload.items():
        if name == "Defaults":
            continue
        if not isinstance(definition, dict):
            raise ValueError("{}: definition must be an object".format(name))
        record_type = str(definition.get("Type", ""))
        if record_type in {"Folder", "SmartFolder"}:
            walk(name, definition, defaults)
        elif record_type.startswith("Job:"):
            if name in job_ids:
                raise ValueError("duplicate Control-M job name: {}".format(name))
            job_ids.add(name)
            definitions.append((name, {**defaults, **definition}, None))
        elif record_type == "Flow":
            raise ValueError(
                "{}: top-level Flow requires a Folder scope".format(name)
            )
        else:
            raise ValueError("{}: unsupported Control-M Type {}".format(name, record_type or "<missing>"))
    if not definitions:
        raise ValueError("Control-M export contains no jobs")
    job_locations = {name: folder_name for name, _, folder_name in definitions}
    return tuple(
        _convert(name, definition, folder_name, job_locations, context, flow_edges)
        for name, definition, folder_name in definitions
    )


def _flow_edges(
    folder_name: str,
    flow_name: str,
    definition: Mapping[str, object],
    folder: Mapping[str, object],
) -> List[Tuple[str, str]]:
    """Compile ``Type: Flow`` sequences into SUCCESS dependency edges.

    ``Sequence: [a, b, c]`` orders execution: each job starts after its
    predecessor ends OK. Jobs referenced from other folders are rejected.
    """
    sequence = definition.get("Sequence")
    if not isinstance(sequence, list) or len(sequence) < 2:
        if isinstance(sequence, list) and len(sequence) < 2:
            return []
        raise ValueError("{}: Flow requires a Sequence list".format(flow_name))
    edges = []
    for before, after in zip(sequence, sequence[1:], strict=False):
        before_name, after_name = str(before), str(after)
        for member in (before_name, after_name):
            member_definition = folder.get(member)
            if member == flow_name or not isinstance(member_definition, dict):
                raise ValueError(
                    "{}: Flow member {} is not a job in folder {}".format(
                        flow_name, member, folder_name
                    )
                )
        edges.append((before_name, after_name))
    return edges


def _convert(
    name: str,
    definition: Mapping[str, object],
    folder_name: Optional[str],
    job_locations: Mapping[str, Optional[str]],
    context: ControlMImportContext,
    flow_edges: List[Tuple[str, str]],
) -> ImportedControlMJob:
    record_type = _text(definition.get("Type"))
    if record_type == "Job:Command":
        command = _text(definition.get("Command"))
        if not command:
            raise ValueError("{}: Command is required".format(name))
    elif record_type == "Job:Script":
        # Script jobs reference a file instead of an inline command. Both
        # spellings appear in the wild: legacy exports use "File Path"/
        # "File Name", Automation API samples use FilePath/FileName.
        file_path = (_text(definition.get("File Path")) or _text(definition.get("FilePath"))).rstrip("/")
        file_name = _text(definition.get("File Name")) or _text(definition.get("FileName"))
        if not file_path or not file_name:
            raise ValueError("{}: Job:Script requires File Path and File Name".format(name))
        command = "{} {}".format(file_path, file_name)
    elif record_type == "Job:EmbeddedScript":
        script = _text(definition.get("Script"))
        if not script:
            raise ValueError("{}: Job:EmbeddedScript requires Script".format(name))
        command = script
    else:
        raise ValueError("{}: unsupported Control-M Type {}".format(name, record_type or "<missing>"))

    cyclic_trigger = _cyclic_trigger(name, definition, context.time_zone)

    profile = _text(definition.get("ConnectionProfile"))
    binding = _binding(name, profile, context)
    control_resource = _control_resource(name, definition.get("ControlResources"))
    launch_resources = RuntimeResources(
        pool=control_resource[0] if control_resource else None,
        lock_mode=control_resource[1] if control_resource else LockMode.SHARED,
    )
    dependencies = _input_events(name, definition.get("EventsToWaitFor"))
    # Type: Flow sequences from the enclosing folder become SUCCESS edges.
    dependencies = dependencies + tuple(
        JobDependency(job_id=before, condition=DependencyCondition.SUCCESS)
        for before, after in flow_edges
        if after == name and before not in {item.job_id for item in dependencies}
    )
    actions = _actions(
        name,
        definition.get("EventsToAdd"),
        definition.get("IfActions"),
        job_locations,
    )
    actions = actions + _modern_if_actions(name, definition, job_locations)
    quantitative_resource = _quantitative_resource(name, definition.get("QuantitativeResources"))
    if cyclic_trigger is not None and definition.get("When") is not None:
        raise ValueError(
            "{}: cyclic scheduling cannot be combined with a When window".format(name)
        )
    time_trigger = cyclic_trigger or _time_trigger(name, definition.get("When"), context.time_zone)

    recovery_policy, warnings = recovery_for(
        name, "RerunLimit", _integer(name, "RerunLimit", definition.get("RerunLimit"), default=0))
    job = JobDefinition(
        job_id=name,
        name=_text(definition.get("Description")) or name,
        project_id=context.project_id,
        job_type="batch",
        launch_spec=LaunchSpec(
            runtime_type=RuntimeType.SHELL,
            target_environment_ref=binding.target_environment_ref,
            execution_mode=ExecutionMode.LOCAL_POD,
            resources=launch_resources,
            image=binding.image,
            command=["/bin/sh", "-c", command],
            runtime_identity_ref=binding.runtime_identity_ref,
        ),
        recovery_policy=recovery_policy,
    )
    has_trigger = any((time_trigger, dependencies, quantitative_resource))
    if not has_trigger:
        if actions:
            raise ValueError(
                "{}: manually-ordered jobs cannot carry If/event actions yet; "
                "attach the actions to a scheduled job or restructure".format(name)
            )
        return ImportedControlMJob(job=job, schedule=None, warnings=warnings)
    return ImportedControlMJob(
        job=job,
        warnings=warnings,
        schedule=ScheduledJob(
            tenant_id=context.tenant_id,
            child_airflow_ref=context.child_airflow_ref,
            environment_name=context.environment_name,
            job=job,
            time_trigger=time_trigger,
            dependencies=dependencies,
            global_resource=quantitative_resource,
            actions=actions,
            group_id=folder_name,
        ),
    )


def _binding(
    name: str,
    profile: str,
    context: ControlMImportContext,
) -> ControlMEnvironmentBinding:
    if not profile:
        return context.default_binding
    try:
        return context.connection_profiles[profile]
    except KeyError as error:
        raise ValueError("{}: unknown ConnectionProfile {}".format(name, profile)) from error


def _cyclic_trigger(
    name: str,
    definition: Mapping[str, object],
    time_zone: str,
) -> Optional[TimeTrigger]:
    """Map Control-M cyclic reruns onto an exact cron step.

    A cyclic job re-orders itself every ``IntervalTime`` minutes. Only
    intervals with an even cron cadence map exactly: divisors of 60 become
    minute steps, whole-hour divisors of the day become hour steps. Anything
    else (uneven cadences, bounded ToTime windows) has no exact equivalent
    and is rejected rather than approximated.
    """
    if not definition.get("Cyclic"):
        return None
    if definition.get("ToTime"):
        raise ValueError(
            "{}: cyclic scheduling with ToTime windows is not supported".format(name)
        )
    interval = _integer(name, "IntervalTime", definition.get("IntervalTime"), default=0)
    if interval < 1:
        raise ValueError("{}: cyclic scheduling requires IntervalTime".format(name))
    if interval <= 59 and 60 % interval == 0:
        cron = "*/{} * * * *".format(interval)
    elif interval % 60 == 0 and 24 % (interval // 60) == 0:
        cron = "0 */{} * * *".format(interval // 60)
    else:
        raise ValueError(
            "{}: cyclic interval {} minutes has no exact cron step".format(name, interval)
        )
    return TimeTrigger(time_zone=time_zone, cron=cron)


def _time_trigger(name: str, value: object, time_zone: str) -> Optional[TimeTrigger]:
    if value is None:
        return None
    when = _mapping(name, "When", value)
    from_time = _text(when.get("FromTime"))
    calendar = _text(when.get("Calendar")) or None
    weekdays = _string_list(name, "When.WeekDays", when.get("WeekDays", []))
    months = _string_list(name, "When.Months", when.get("Months", []))
    month_days = _string_list(name, "When.MonthDays", when.get("MonthDays", []))
    if not any((from_time, calendar, weekdays, months, month_days)):
        return None
    if not from_time:
        raise ValueError("{}: When requires FromTime".format(name))
    clock = _clock(name, from_time)
    parsed_months = frozenset(_enum_value(name, "month", item, _MONTHS) for item in months)
    if month_days or weekdays:
        # Compile the whole day selection into one cron expression. Standard
        # cron ORs day-of-month and day-of-week when both are restricted,
        # which matches Control-M's combined-selection semantics.
        days = []
        for day in month_days:
            if not day.isdigit() or not 1 <= int(day) <= 31:
                raise ValueError("{}: unsupported MonthDay {}".format(name, day))
            days.append(str(int(day)))
        cron = "{} {} {} * {}".format(
            clock.minute,
            clock.hour,
            ",".join(days) if days else "*",
            ",".join(str(_enum_value(name, "weekday", item, _WEEKDAYS)) for item in weekdays),
        )
        return TimeTrigger(
            time_zone=time_zone, cron=cron, months=parsed_months, business_calendar_id=calendar
        )
    return TimeTrigger(
        time_zone=time_zone,
        run_times=(clock,),
        business_calendar_id=calendar,
    )


def _input_events(name: str, value: object) -> Tuple[JobDependency, ...]:
    tokens = _event_names(name, "EventsToWaitFor", value)
    if len(tokens) != len(set(tokens)):
        raise ValueError("{}: duplicate input event".format(name))
    return tuple(
        JobDependency(named_token=token, condition=DependencyCondition.SUCCESS)
        for token in tokens
    )


def _actions(
    name: str,
    output_value: object,
    if_value: object,
    job_locations: Mapping[str, Optional[str]],
) -> Tuple[JobAction, ...]:
    output_tokens = _event_names(name, "EventsToAdd", output_value)
    if len(output_tokens) != len(set(output_tokens)):
        raise ValueError("{}: duplicate output event".format(name))
    actions = [
        JobAction(ActionEvent.SUCCESS, ActionType.SET_SIGNAL, {"signal": token})
        for token in output_tokens
    ]
    if if_value is None:
        return tuple(actions)
    for item in _object_list(name, "IfActions", if_value):
        condition = _text(item.get("If")).upper()
        try:
            event = _ACTION_EVENTS[condition]
        except KeyError as error:
            raise ValueError("{}: unsupported IfActions condition {}".format(name, condition)) from error
        action = _mapping(name, "IfActions.Do", item.get("Do"))
        action_type = _text(action.get("Type"))
        if action_type == "Action:Notify":
            channel = _text(action.get("Destination"))
            if not channel:
                raise ValueError("{}: notify Destination is required".format(name))
            actions.append(JobAction(event, ActionType.NOTIFY, {"channel": channel}))
        elif action_type == "Action:Rerun":
            actions.append(JobAction(event, ActionType.RERUN))
        elif action_type == "Action:AddEvents":
            tokens = _event_names(name, "IfActions.Do.Events", action.get("Events"))
            if not tokens:
                raise ValueError("{}: Action:AddEvents requires Events".format(name))
            if len(tokens) != len(set(tokens)):
                raise ValueError("{}: duplicate conditional output event".format(name))
            actions.extend(
                JobAction(event, ActionType.SET_SIGNAL, {"signal": token})
                for token in tokens
            )
        elif action_type == "Action:Run":
            target_job = _text(action.get("Job"))
            target_folder = _text(action.get("Folder"))
            if not target_job or not target_folder:
                raise ValueError("{}: Action:Run requires Folder and Job".format(name))
            try:
                imported_folder = job_locations[target_job]
            except KeyError as error:
                raise ValueError(
                    "{}: Action:Run target job {} is not in the export".format(name, target_job)
                ) from error
            if imported_folder != target_folder:
                raise ValueError(
                    "{}: Action:Run target {}/{} is not in the export".format(
                        name, target_folder, target_job
                    )
                )
            if target_job == name:
                raise ValueError("{}: Action:Run cannot target its own job".format(name))
            unsupported = (
                "Lib",
                "Date",
                "ControlmServer",
                "Variables",
                "RunAsIndependentFlow",
            )
            if any(action.get(field) not in (None, "", False, [], {}) for field in unsupported):
                raise ValueError("{}: Action:Run options are not supported".format(name))
            actions.append(
                JobAction(event, ActionType.FORCE_DOWNSTREAM, {"job_id": target_job})
            )
        else:
            raise ValueError("{}: unsupported IfActions action {}".format(name, action_type))
    return tuple(actions)


def _modern_if_actions(
    name: str,
    definition: Mapping[str, object],
    job_locations: Mapping[str, Optional[str]],
) -> Tuple[JobAction, ...]:
    """Map Automation API ``Type: If`` blocks (any key) onto actions.

    ``CompletionStatus`` selects the event (NOTOK/OK); ``Mail`` bodies map to
    NOTIFY with the destination as channel name — operators define a webhook
    channel of that name to receive it. ``Correction: {Type: Run, Folder}``
    maps to forcing the target folder's first imported job, which chains the
    rest through its Flow dependencies.
    """
    actions = []
    for key, value in definition.items():
        if key in _FOLDER_FIELDS or not isinstance(value, dict):
            continue
        if str(value.get("Type", "")) != "If":
            continue
        status = _text(value.get("CompletionStatus")).upper()
        try:
            event = _ACTION_EVENTS[status]
        except KeyError as error:
            raise ValueError("{}: unsupported If CompletionStatus {}".format(name, status)) from error
        for body_key, body in value.items():
            if body_key in {"Type", "CompletionStatus"} or not isinstance(body, dict):
                continue
            body_type = _text(body.get("Type"))
            if body_type == "Mail":
                destination = _text(body.get("To"))
                if not destination:
                    raise ValueError("{}: Mail action requires To".format(name))
                actions.append(JobAction(event, ActionType.NOTIFY, {"channel": destination}))
            elif body_type == "Run":
                target_folder = _text(body.get("Folder"))
                if not target_folder:
                    raise ValueError("{}: corrective Run requires Folder".format(name))
                members = sorted(
                    member
                    for member, location in job_locations.items()
                    if location == target_folder
                )
                if not members:
                    raise ValueError(
                        "{}: corrective folder {} is not in the export".format(name, target_folder)
                    )
                actions.append(
                    JobAction(event, ActionType.FORCE_DOWNSTREAM, {"job_id": members[0]})
                )
            else:
                raise ValueError("{}: unsupported If action {}".format(name, body_type))
    return tuple(actions)


def _quantitative_resource(name: str, value: object) -> Optional[ResourceRequirement]:
    items = _object_list(name, "QuantitativeResources", value)
    if not items:
        return None
    if len(items) != 1:
        raise ValueError("{}: only one quantitative resource is supported".format(name))
    resource = _text(items[0].get("Resource"))
    if not resource:
        raise ValueError("{}: quantitative Resource is required".format(name))
    return ResourceRequirement(
        resource=resource,
        amount=_integer(name, "Quantity", items[0].get("Quantity"), default=1, minimum=1),
    )


def _control_resource(name: str, value: object) -> Optional[Tuple[str, LockMode]]:
    items = _object_list(name, "ControlResources", value)
    if not items:
        return None
    if len(items) != 1:
        raise ValueError("{}: only one control resource is supported".format(name))
    resource = _text(items[0].get("Resource"))
    mode = _text(items[0].get("Type")) or "Shared"
    if not resource:
        raise ValueError("{}: control Resource is required".format(name))
    modes = {"SHARED": LockMode.SHARED, "EXCLUSIVE": LockMode.EXCLUSIVE}
    try:
        return resource, modes[mode.upper()]
    except KeyError as error:
        raise ValueError("{}: unsupported control resource Type {}".format(name, mode)) from error


def _event_names(name: str, field_name: str, value: object) -> List[str]:
    if value is None:
        return []
    values = value
    if isinstance(value, dict):
        values = value.get("Events", [])
    if not isinstance(values, list):
        raise ValueError("{}: {} must be a list or Events object".format(name, field_name))
    result = []
    for item in values:
        if isinstance(item, dict):
            token = _text(item.get("Event"))
            event_date = _text(item.get("Date"))
            if event_date and event_date != "OrderDate":
                raise ValueError(
                    "{}: {} event Date {} is not supported".format(name, field_name, event_date)
                )
        else:
            token = _text(item)
        if not token:
            raise ValueError("{}: {} contains an empty event".format(name, field_name))
        result.append(token)
    return result


def _clock(name: str, value: str) -> time:
    normalized = value.strip()
    if len(normalized) == 4 and normalized.isdigit():
        normalized = "{}:{}".format(normalized[:2], normalized[2:])
    try:
        return time.fromisoformat(normalized)
    except ValueError as error:
        raise ValueError("{}: invalid FromTime {}".format(name, value)) from error


def _enum_value(name: str, label: str, value: str, choices: Mapping[str, int]) -> int:
    try:
        return choices[value.upper()]
    except KeyError as error:
        raise ValueError("{}: unsupported {} {}".format(name, label, value)) from error


def _integer(
    name: str,
    field_name: str,
    value: object,
    default: int,
    minimum: int = 0,
) -> int:
    if value is None or value == "":
        return default
    try:
        parsed = int(value)
    except (TypeError, ValueError) as error:
        raise ValueError("{}: {} must be an integer".format(name, field_name)) from error
    if parsed < minimum:
        raise ValueError("{}: {} must be at least {}".format(name, field_name, minimum))
    return parsed


def _mapping(name: str, field_name: str, value: object) -> Mapping[str, object]:
    if not isinstance(value, dict):
        raise ValueError("{}: {} must be an object".format(name, field_name))
    return value


def _object_list(name: str, field_name: str, value: object) -> List[Mapping[str, object]]:
    if value is None:
        return []
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise ValueError("{}: {} must be a list of objects".format(name, field_name))
    return value


def _string_list(name: str, field_name: str, value: object) -> List[str]:
    if not isinstance(value, list) or any(not isinstance(item, str) for item in value):
        raise ValueError("{}: {} must be a list of strings".format(name, field_name))
    return value


def _text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""