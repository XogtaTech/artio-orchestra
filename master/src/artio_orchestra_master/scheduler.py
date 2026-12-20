from dataclasses import dataclass, field
from datetime import datetime, time
from typing import Dict, FrozenSet, Mapping, Optional, Protocol, Tuple
from uuid import NAMESPACE_URL, uuid4, uuid5
from zoneinfo import ZoneInfo

from croniter import croniter

from artio_orchestra_calendar import CalendarRegistry
from artio_orchestra_core import (
    DependencyCondition,
    DependencyLogic,
    Envelope,
    JobAction,
    JobDependency,
    MessageType,
    MisfirePolicy,
    OutcomeStatus,
    TriggerContext,
    TriggerType,
    WorkDispatch,
)
from artio_orchestra_master.registry import JobDefinition


@dataclass(frozen=True)
class TimeTrigger:
    time_zone: str
    cron: Optional[str] = None
    run_times: Tuple[time, ...] = ()
    days_of_week: FrozenSet[int] = frozenset()
    months: FrozenSet[int] = frozenset()
    business_calendar_id: Optional[str] = None
    include_calendar: Optional[str] = None
    exclude_calendar: Optional[str] = None
    nth_business_day: Optional[int] = None

    def __post_init__(self) -> None:
        ZoneInfo(self.time_zone)
        if not self.cron and not self.run_times:
            raise ValueError("time trigger requires cron or run_times")
        if self.cron and not croniter.is_valid(self.cron):
            raise ValueError("invalid cron expression")
        if self.days_of_week and not self.days_of_week <= set(range(7)):
            raise ValueError("days_of_week must contain values 0 through 6")
        if self.months and not self.months <= set(range(1, 13)):
            raise ValueError("months must contain values 1 through 12")


@dataclass(frozen=True)
class EventTrigger:
    event_key: str

    def __post_init__(self) -> None:
        if not self.event_key.strip():
            raise ValueError("event_key is required")


@dataclass(frozen=True)
class ResourceRequirement:
    resource: str
    amount: int = 1

    def __post_init__(self) -> None:
        if not self.resource.strip() or self.amount < 1:
            raise ValueError("resource and a positive amount are required")


@dataclass(frozen=True)
class ScheduledJob:
    tenant_id: str
    child_airflow_ref: str
    environment_name: str
    job: JobDefinition
    time_trigger: Optional[TimeTrigger] = None
    dependencies: Tuple[JobDependency, ...] = ()
    dependency_logic: DependencyLogic = DependencyLogic.ALL
    # A schedule may wait on several events; any one of them fires it. The
    # singular field is retained so existing callers keep working, and is
    # normalised into the tuple below.
    event_trigger: Optional[EventTrigger] = None
    event_triggers: Tuple[EventTrigger, ...] = ()
    global_resource: Optional[ResourceRequirement] = None
    local_trigger_details: Mapping[str, str] = field(default_factory=dict)
    actions: Tuple[JobAction, ...] = ()
    group_id: Optional[str] = None
    earliest_start: Optional[datetime] = None
    latest_start: Optional[datetime] = None
    must_complete_by: Optional[datetime] = None
    misfire_policy: MisfirePolicy = MisfirePolicy.SKIP

    def __post_init__(self) -> None:
        if not self.tenant_id.strip() or not self.child_airflow_ref.strip():
            raise ValueError("tenant_id and child_airflow_ref are required")
        merged = tuple(self.event_triggers)
        if self.event_trigger and self.event_trigger not in merged:
            merged = (self.event_trigger,) + merged
        keys = [trigger.event_key for trigger in merged]
        if len(set(keys)) != len(keys):
            raise ValueError("event triggers must be distinct")
        object.__setattr__(self, "event_triggers", merged)
        object.__setattr__(self, "event_trigger", merged[0] if merged else None)
        if not any(
            (
                self.time_trigger,
                self.dependencies,
                merged,
                self.global_resource,
                self.local_trigger_details,
            )
        ):
            raise ValueError("scheduled job requires at least one trigger")
        for value in (self.earliest_start, self.latest_start, self.must_complete_by):
            if value is not None and value.tzinfo is None:
                raise ValueError("scheduler guards must be timezone-aware")
        if self.earliest_start and self.latest_start and self.earliest_start > self.latest_start:
            raise ValueError("earliest_start cannot be after latest_start")
        if self.earliest_start and self.must_complete_by and self.earliest_start >= self.must_complete_by:
            raise ValueError("earliest_start must be before must_complete_by")
        if self.latest_start and self.must_complete_by and self.latest_start >= self.must_complete_by:
            raise ValueError("latest_start must be before must_complete_by")


@dataclass(frozen=True)
class SchedulerState:
    outcomes: Mapping[Tuple[str, str], OutcomeStatus] = field(default_factory=dict)
    outcome_times: Mapping[Tuple[str, str], datetime] = field(default_factory=dict)
    exit_codes: Mapping[Tuple[str, str], int] = field(default_factory=dict)
    # (project_id, job_id) -> the outputs of the job's latest outcome. A run
    # that was released by a control file reports its parameters here as
    # param.<name>, and a job that depends on it runs with the same ones.
    outcome_outputs: Mapping[Tuple[str, str], Mapping[str, str]] = field(default_factory=dict)
    signals: FrozenSet[str] = frozenset()
    project_signals: FrozenSet[Tuple[str, str]] = frozenset()
    events: FrozenSet[str] = frozenset()
    project_events: FrozenSet[Tuple[str, str]] = frozenset()
    # (project_id, group_id) -> job IDs scheduled into that group.
    group_members: Mapping[Tuple[str, str], Tuple[str, ...]] = field(default_factory=dict)
    available_resources: Mapping[str, int] = field(default_factory=dict)
    project_resources: Mapping[Tuple[str, str], int] = field(default_factory=dict)
    running_jobs: Mapping[Tuple[str, str], int] = field(default_factory=dict)


@dataclass(frozen=True)
class Readiness:
    ready: bool
    reasons: Tuple[str, ...] = ()


def build_work_dispatch(
    scheduled: ScheduledJob,
    at: datetime,
    trigger_type: TriggerType,
    details: Optional[Mapping[str, str]] = None,
    scheduled_for: Optional[datetime] = None,
    message_id: Optional[str] = None,
    correlation_id: Optional[str] = None,
    source: str = "master.scheduler",
    schedule_instance_id: Optional[str] = None,
    attempt_number: int = 0,
    parent_attempt_id: Optional[str] = None,
) -> WorkDispatch:
    job = scheduled.job
    return WorkDispatch(
        envelope=Envelope(
            message_id=message_id or str(uuid4()),
            correlation_id=correlation_id or str(uuid4()),
            message_type=MessageType.WORK_DISPATCH,
            timestamp=at,
            source=source,
            target="unresolved",
            project_id=job.project_id,
            tenant_id=scheduled.tenant_id,
            extra_attributes=job.extra_attributes,
        ),
        child_airflow_ref=scheduled.child_airflow_ref,
        environment=scheduled.environment_name,
        job_id=job.job_id,
        job_type=job.job_type,
        schedule_instance_id=schedule_instance_id or "",
        attempt_number=attempt_number,
        parent_attempt_id=parent_attempt_id,
        priority=job.priority,
        dependencies=list(scheduled.dependencies),
        dependency_logic=scheduled.dependency_logic,
        timeout_seconds=job.timeout_seconds,
        retries=job.retries,
        launch_spec=job.launch_spec,
        trigger_context=TriggerContext(
            trigger_type=trigger_type,
            triggered_at=at,
            scheduled_for=scheduled_for,
            details=dict(details or {}),
        ),
        actions=list(scheduled.actions),
        group_id=scheduled.group_id,
        earliest_start=scheduled.earliest_start,
        latest_start=scheduled.latest_start,
        must_complete_by=scheduled.must_complete_by,
        misfire_policy=scheduled.misfire_policy,
    )


def scheduled_trigger_type(scheduled: ScheduledJob) -> TriggerType:
    # A watch is the trigger whenever the schedule names one: a dependency
    # or a time window on the same schedule gates when the watch may start,
    # it does not replace what releases the run.
    if scheduled.local_trigger_details.get("watch_path"):
        return TriggerType.FILE_WATCH
    if scheduled.time_trigger:
        return TriggerType.TIME
    if scheduled.dependencies:
        return TriggerType.JOB_DEPENDENCY
    if scheduled.event_triggers:
        return TriggerType.EVENT
    if scheduled.global_resource:
        return TriggerType.RESOURCE
    return TriggerType.FILE_WATCH


class DispatchPort(Protocol):
    def dispatch(self, work: WorkDispatch, preferred_agent: Optional[str] = None) -> WorkDispatch:
        ...


class MasterScheduler:
    def __init__(self, calendars: CalendarRegistry, dispatcher: DispatchPort) -> None:
        self._calendars = calendars
        self._dispatcher = dispatcher

    def evaluate(self, scheduled: ScheduledJob, at: datetime, state: SchedulerState) -> Readiness:
        if at.tzinfo is None:
            raise ValueError("scheduler evaluation time must be timezone-aware")
        reasons = []
        if not scheduled.job.enabled:
            reasons.append("job-disabled")
        if scheduled.earliest_start and at < scheduled.earliest_start:
            reasons.append("before-earliest-start")
        if scheduled.latest_start and at > scheduled.latest_start:
            reasons.append("after-latest-start")
        if scheduled.must_complete_by and at >= scheduled.must_complete_by:
            reasons.append("completion-deadline-passed")
        if scheduled.time_trigger and not self._time_ready(scheduled.time_trigger, at):
            reasons.append("time-trigger-not-ready")
        if scheduled.dependencies and not self.dependencies_ready(scheduled, at, state):
            reasons.append("dependencies-not-ready")
        if scheduled.event_triggers and self._fired_event(scheduled, state) is None:
            reasons.append("event-not-ready")
        if scheduled.global_resource:
            available = state.project_resources.get(
                (scheduled.job.project_id, scheduled.global_resource.resource),
                state.available_resources.get(scheduled.global_resource.resource, 0),
            )
            if available < scheduled.global_resource.amount:
                reasons.append("global-resource-not-ready")
        max_concurrent = scheduled.job.launch_spec.resources.max_concurrent
        running = state.running_jobs.get((scheduled.job.project_id, scheduled.job.job_id), 0)
        if max_concurrent is not None and running >= max_concurrent:
            reasons.append("max-concurrent-reached")
        return Readiness(ready=not reasons, reasons=tuple(reasons))

    def dispatch_if_ready(
        self, scheduled: ScheduledJob, at: datetime, state: SchedulerState
    ) -> Optional[WorkDispatch]:
        readiness = self.evaluate(scheduled, at, state)
        if not readiness.ready:
            return None
        details: Dict[str, str] = {
            **self.inherited_parameters(scheduled, state),
            **dict(scheduled.local_trigger_details),
        }
        fired = self._fired_event(scheduled, state)
        if fired is not None:
            details["event_key"] = fired
            if len(scheduled.event_triggers) > 1:
                # Record the full set so the run shows which of several
                # configured events actually released it.
                details["event_keys"] = ",".join(
                    trigger.event_key for trigger in scheduled.event_triggers
                )
        if scheduled.global_resource:
            details["global_resource"] = scheduled.global_resource.resource
            details["resource_amount"] = str(scheduled.global_resource.amount)
        identity = "artio-orchestra-schedule:{}:{}:{}".format(
            scheduled.job.project_id,
            scheduled.job.job_id,
            at.isoformat(),
        )
        work = build_work_dispatch(
            scheduled,
            at,
            scheduled_trigger_type(scheduled),
            details,
            scheduled_for=at if scheduled.time_trigger else None,
            message_id=str(uuid5(NAMESPACE_URL, identity + ":message")),
            correlation_id=str(uuid5(NAMESPACE_URL, identity + ":correlation")),
            schedule_instance_id=str(uuid5(NAMESPACE_URL, identity + ":run")),
        )
        return self._dispatcher.dispatch(work)

    def _time_ready(self, trigger: TimeTrigger, at: datetime) -> bool:
        local = at.astimezone(ZoneInfo(trigger.time_zone))
        if trigger.months and local.month not in trigger.months:
            return False
        if trigger.days_of_week and local.weekday() not in trigger.days_of_week:
            return False
        if trigger.cron and not croniter.match(trigger.cron, local):
            return False
        if trigger.run_times and not any(
            local.hour == run_at.hour and local.minute == run_at.minute
            for run_at in trigger.run_times
        ):
            return False
        return self._calendars.evaluate(
            local.date(),
            business_calendar_id=trigger.business_calendar_id,
            include_calendar=trigger.include_calendar,
            exclude_calendar=trigger.exclude_calendar,
            nth_business_day=trigger.nth_business_day,
        )

    def is_time_ready(self, trigger: TimeTrigger, at: datetime) -> bool:
        if at.tzinfo is None:
            raise ValueError("scheduler evaluation time must be timezone-aware")
        return self._time_ready(trigger, at)

    @staticmethod
    def _fired_event(scheduled: ScheduledJob, state: SchedulerState) -> Optional[str]:
        """Return the first configured event that has occurred, if any."""
        for trigger in scheduled.event_triggers:
            scoped = (scheduled.job.project_id, trigger.event_key)
            if trigger.event_key in state.events or scoped in state.project_events:
                return trigger.event_key
        return None

    @staticmethod
    def _dependency_project(dependency, scheduled: ScheduledJob) -> str:
        """The project a dependency is evaluated in.

        `project_id` is honoured only when the dependency declares itself
        cross-project. A dependency naming another project while saying it is
        not cross-project used to be evaluated against that other project
        anyway: a schedule declared to stay inside its own project waited on,
        and was released by, a project it had said nothing about. The
        declaration is what the operator reasons with, so the declaration wins
        and the stray project id is ignored.
        """
        if dependency.cross_project and dependency.project_id:
            return dependency.project_id

        return scheduled.job.project_id

    @classmethod
    def dependencies_ready(cls, scheduled: ScheduledJob, at: datetime, state: SchedulerState) -> bool:
        values = []
        for dependency in scheduled.dependencies:
            if dependency.group_id:
                project_id = cls._dependency_project(dependency, scheduled)
                members = state.group_members.get((project_id, dependency.group_id), ())
                # An unknown or empty group is never satisfied; releasing work
                # because a group has no members would silently skip the gate.
                values.append(
                    bool(members)
                    and all(
                        cls._job_condition_met(dependency, project_id, member, at, state)
                        for member in members
                    )
                )
                continue
            if dependency.named_token:
                project_id = cls._dependency_project(dependency, scheduled)
                values.append(
                    dependency.named_token in state.signals
                    or (project_id, dependency.named_token) in state.project_signals
                )
                continue
            project_id = cls._dependency_project(dependency, scheduled)
            values.append(
                cls._job_condition_met(dependency, project_id, dependency.job_id or "", at, state)
            )
        return all(values) if scheduled.dependency_logic is DependencyLogic.ALL else any(values)

    @staticmethod
    def inherited_parameters(scheduled: ScheduledJob, state: SchedulerState) -> Dict[str, str]:
        """The run parameters a dependent job takes from the jobs it waited
        for: every ``param.<name>`` in a dependency's latest outcome outputs.

        An ingestion released by a control file ran with the file's
        business_date; the SCD2 build and the aggregations that depend on it
        are for that same day, and nobody should have to type it again. Where
        two dependencies disagree the later one in the declaration wins, and
        anything the schedule or the request says itself wins over both.
        """
        out: Dict[str, str] = {}
        for dependency in scheduled.dependencies:
            if dependency.group_id or dependency.named_token or not dependency.job_id:
                continue
            # The same resolution the dependency is evaluated with. Reading
            # `project_id` raw here honoured a foreign project that
            # cross_project had already refused: the dependency was waited on
            # in its own project and the parameters were inherited from
            # another one, so a job could be released by finance and take
            # risk's business date. New submissions are rejected at the API,
            # but a schedule stored before that check is still read here.
            project_id = MasterScheduler._dependency_project(dependency, scheduled)
            outputs = state.outcome_outputs.get((project_id, dependency.job_id), {})
            for key, value in outputs.items():
                if key.startswith("param."):
                    # Inherited, and marked so: the Agent puts these under
                    # the run's own parameters and under the control file
                    # that released it, so a stale value from upstream never
                    # outranks what the run was actually asked for.
                    out["inherited." + key] = value
        return out

    @staticmethod
    def _job_condition_met(
        dependency: JobDependency,
        project_id: str,
        job_id: str,
        at: datetime,
        state: SchedulerState,
    ) -> bool:
        key = (project_id, job_id)
        status = state.outcomes.get(key)
        # COMMITTED_PENDING meets none of SUCCESS, FAILURE or DONE. Its rows
        # are in the destination, so it did not fail; its evidence (or
        # checkpoint) is not, so it is not done either. A dependant waits
        # until the delivered bundle moves the run to SUCCESS, or until the
        # job's next run finishes. STARTED is met: the run did start.
        matches = {
            DependencyCondition.SUCCESS: status is OutcomeStatus.SUCCESS,
            DependencyCondition.FAILURE: status is OutcomeStatus.FAILED,
            DependencyCondition.DONE: status in {
                OutcomeStatus.SUCCESS,
                OutcomeStatus.FAILED,
                OutcomeStatus.SKIPPED,
                OutcomeStatus.CANCELLED,
            },
            DependencyCondition.STARTED: status is not None,
        }[dependency.condition]
        if dependency.exit_codes:
            matches = matches and state.exit_codes.get(key) in dependency.exit_codes
        if dependency.lookback_seconds is not None:
            outcome_at = state.outcome_times.get(key)
            matches = matches and outcome_at is not None and (
                at - outcome_at
            ).total_seconds() <= dependency.lookback_seconds
        return matches

    @staticmethod
    def _trigger_type(scheduled: ScheduledJob) -> TriggerType:
        return scheduled_trigger_type(scheduled)
