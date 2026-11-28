import sqlite3
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from threading import RLock
import os
from typing import Dict, Iterable, List, Optional, Protocol, Sequence, Tuple, Union
from uuid import NAMESPACE_URL, uuid5
from zoneinfo import ZoneInfo

from croniter import croniter

from artio_orchestra_core import MisfirePolicy, OutcomeStatus, WorkDispatch
from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns
from artio_orchestra_master.scheduler import MasterScheduler, ScheduledJob, SchedulerState, TimeTrigger, build_work_dispatch, scheduled_trigger_type


class ScheduleSource(Protocol):
    def scheduled_jobs(self) -> Iterable[ScheduledJob]:
        ...


def run_identity_parameters() -> Tuple[str, ...]:
    """The run parameters that identify a run of the business, by name.

    ``business_date`` by default: it is what a control file names, what an
    operator's request carries, and what every run downstream inherits.
    ``ARTIO_ORCHESTRA_RUN_IDENTITY_PARAMETERS`` (comma-separated) overrides it for an
    estate whose runs are identified some other way.
    """
    raw = os.environ.get("ARTIO_ORCHESTRA_RUN_IDENTITY_PARAMETERS", "business_date")
    return tuple(p.strip() for p in raw.split(",") if p.strip())


def _group_members(schedules: Sequence[ScheduledJob]) -> Dict[Tuple[str, str], Tuple[str, ...]]:
    """Map every (project, group) to the job IDs scheduled into it."""
    members: Dict[Tuple[str, str], List[str]] = {}
    for scheduled in schedules:
        if not scheduled.group_id:
            continue
        members.setdefault(
            (scheduled.job.project_id, scheduled.group_id), []
        ).append(scheduled.job.job_id)
    return {key: tuple(sorted(value)) for key, value in members.items()}


class NotificationSlaEscalation:
    """Enqueue an operator notification when running work breaches its deadline.

    The notification ID is derived deterministically from the tenant, project,
    job, and deadline instant, so repeated evaluations of the same breach —
    including across restarts and leader failovers — collapse into one
    outbox record instead of alert spam.
    """

    def __init__(self, outbox) -> None:
        self._outbox = outbox

    def sla_deadline_breached(
        self, scheduled: ScheduledJob, deadline: datetime, at: datetime
    ) -> None:
        from artio_orchestra_master.notifications import Notification

        job = scheduled.job
        normalized_deadline = (
            deadline.astimezone(timezone.utc).replace(second=0, microsecond=0)
        )
        notification_id = str(
            uuid5(
                NAMESPACE_URL,
                "artio-orchestra-sla:{}:{}:{}:{}".format(
                    scheduled.tenant_id,
                    job.project_id,
                    job.job_id,
                    normalized_deadline.isoformat(),
                ),
            )
        )
        # Every field is derived from the breach identity so repeated
        # evaluations produce byte-identical records that the outbox can
        # deduplicate through its INSERT OR IGNORE contract.
        self._outbox.enqueue(
            Notification(
                notification_id=notification_id,
                project_id=job.project_id,
                channel="sla",
                subject="SLA deadline breached: {}/{}".format(
                    job.project_id, job.job_id
                ),
                message=(
                    "Job '{}' was still running at its must_complete_by "
                    "deadline {} (observed {}).".format(
                        job.job_id,
                        normalized_deadline.isoformat(),
                        at.astimezone(timezone.utc).isoformat(),
                    )
                ),
                created_at=normalized_deadline,
            )
        )


class SchedulerStateSource(Protocol):
    def current_state(self) -> SchedulerState:
        ...


class SlaEscalationPort(Protocol):
    """Raised when running work is still active past its completion deadline."""

    def sla_deadline_breached(
        self, scheduled: ScheduledJob, deadline: datetime, at: datetime
    ) -> None:
        ...


class DispatchLedger(Protocol):
    def claim(self, project_id: str, job_id: str, slot: datetime) -> bool:
        ...

    def complete(self, project_id: str, job_id: str, slot: datetime, work: WorkDispatch) -> None:
        ...

    def release(self, project_id: str, job_id: str, slot: datetime) -> None:
        ...

    def skip(self, project_id: str, job_id: str, slot: datetime) -> None:
        ...

    def last_evaluated(self, project_id: str, job_id: str) -> Optional[datetime]:
        ...

    def advance(self, project_id: str, job_id: str, slot: datetime) -> None:
        ...


class SQLiteDispatchLedger:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        configure_sqlite(self._connection)
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS scheduler_dispatches (
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    slot TEXT NOT NULL,
                    status TEXT NOT NULL CHECK (status IN ('CLAIMED', 'DISPATCHED')),
                    message_id TEXT,
                    claimed_at TEXT NOT NULL,
                    dispatched_at TEXT,
                    PRIMARY KEY (project_id, job_id, slot)
                )
                """
            )
            # Slots that came due while the job was disabled, settled
            # without a run; a claim on one of them is refused.
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS scheduler_skipped_slots (
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    slot TEXT NOT NULL,
                    skipped_at TEXT NOT NULL,
                    PRIMARY KEY (project_id, job_id, slot)
                )
                """
            )
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS scheduler_cursors (
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    last_evaluated TEXT NOT NULL,
                    PRIMARY KEY (project_id, job_id)
                )
                """
            )
        migrate_sqlite(
            self._connection,
            "dispatch-ledger",
            (SQLiteMigration(1, require_columns({
                "scheduler_dispatches": ("project_id", "job_id", "slot", "status", "message_id"),
                "scheduler_cursors": ("project_id", "job_id", "last_evaluated"),
            })),),
        )

    def claim(self, project_id: str, job_id: str, slot: datetime, lease_seconds: int = 60) -> bool:
        normalized = self._normalize(slot)
        claimed_at = datetime.now(timezone.utc)
        expired = claimed_at - timedelta(seconds=lease_seconds)
        with self._lock:
            self._connection.execute("BEGIN IMMEDIATE")
            try:
                skipped = self._connection.execute(
                    """
                    SELECT 1 FROM scheduler_skipped_slots
                    WHERE project_id = ? AND job_id = ? AND slot = ?
                    """,
                    (project_id, job_id, normalized),
                ).fetchone()
                if skipped is not None:
                    self._connection.rollback()
                    return False
                cursor = self._connection.execute(
                    """
                    INSERT OR IGNORE INTO scheduler_dispatches (
                        project_id, job_id, slot, status, claimed_at
                    ) VALUES (?, ?, ?, 'CLAIMED', ?)
                    """,
                    (project_id, job_id, normalized, claimed_at.isoformat()),
                )
                if cursor.rowcount != 1:
                    cursor = self._connection.execute(
                        """
                        UPDATE scheduler_dispatches SET claimed_at = ?
                        WHERE project_id = ? AND job_id = ? AND slot = ?
                          AND status = 'CLAIMED' AND claimed_at <= ?
                        """,
                        (
                            claimed_at.isoformat(), project_id, job_id,
                            normalized, expired.isoformat(),
                        ),
                    )
                self._connection.commit()
                return cursor.rowcount == 1
            except Exception:
                self._connection.rollback()
                raise

    def skip(self, project_id: str, job_id: str, slot: datetime) -> None:
        """Settle a slot without dispatching it: the job was disabled when it
        came due. The row keeps a later claim from firing it."""
        normalized = self._normalize(slot)
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT OR IGNORE INTO scheduler_skipped_slots (
                    project_id, job_id, slot, skipped_at
                ) VALUES (?, ?, ?, ?)
                """,
                (project_id, job_id, normalized, datetime.now(timezone.utc).isoformat()),
            )

    def complete(self, project_id: str, job_id: str, slot: datetime, work: WorkDispatch) -> None:
        normalized = self._normalize(slot)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE scheduler_dispatches
                SET status = 'DISPATCHED', message_id = ?, dispatched_at = ?
                WHERE project_id = ? AND job_id = ? AND slot = ? AND status = 'CLAIMED'
                """,
                (
                    work.envelope.message_id,
                    datetime.now(timezone.utc).isoformat(),
                    project_id,
                    job_id,
                    normalized,
                ),
            )
            if cursor.rowcount != 1:
                raise ValueError("scheduler dispatch claim is not active")

    def release(self, project_id: str, job_id: str, slot: datetime) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                """
                DELETE FROM scheduler_dispatches
                WHERE project_id = ? AND job_id = ? AND slot = ? AND status = 'CLAIMED'
                """,
                (project_id, job_id, self._normalize(slot)),
            )

    def last_evaluated(self, project_id: str, job_id: str) -> Optional[datetime]:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT last_evaluated FROM scheduler_cursors
                WHERE project_id = ? AND job_id = ?
                """,
                (project_id, job_id),
            ).fetchone()
        return datetime.fromisoformat(row[0]) if row is not None else None

    def advance(self, project_id: str, job_id: str, slot: datetime) -> None:
        normalized = self._normalize(slot)
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT INTO scheduler_cursors (project_id, job_id, last_evaluated)
                VALUES (?, ?, ?)
                ON CONFLICT(project_id, job_id) DO UPDATE SET
                    last_evaluated = excluded.last_evaluated
                WHERE excluded.last_evaluated > scheduler_cursors.last_evaluated
                """,
                (project_id, job_id, normalized),
            )

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    @staticmethod
    def _normalize(slot: datetime) -> str:
        if slot.tzinfo is None:
            raise ValueError("scheduler slot must be timezone-aware")
        return slot.astimezone(timezone.utc).replace(second=0, microsecond=0).isoformat()


class SQLiteSchedulerLeaderLease:
    """Durable single-owner lease used to fence scheduler evaluation."""

    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._lock = RLock()
        with self._connection:
            self._connection.execute(
                """
                CREATE TABLE IF NOT EXISTS scheduler_leader_lease (
                    lease_name TEXT PRIMARY KEY,
                    owner_id TEXT NOT NULL,
                    acquired_at TEXT NOT NULL,
                    expires_at TEXT NOT NULL
                )
                """
            )

    def acquire(self, owner_id: str, at: datetime, lease_seconds: int = 60) -> bool:
        if not owner_id.strip():
            raise ValueError("scheduler leader owner_id is required")
        if at.tzinfo is None:
            raise ValueError("scheduler leader timestamp must be timezone-aware")
        if lease_seconds < 1:
            raise ValueError("scheduler leader lease seconds must be positive")
        normalized = at.astimezone(timezone.utc)
        expires = normalized + timedelta(seconds=lease_seconds)
        with self._lock:
            self._connection.execute("BEGIN IMMEDIATE")
            try:
                row = self._connection.execute(
                    "SELECT owner_id, expires_at FROM scheduler_leader_lease WHERE lease_name = ?",
                    ("scheduler",),
                ).fetchone()
                if row is not None and row[0] != owner_id:
                    current_expiry = datetime.fromisoformat(row[1])
                    if current_expiry > normalized:
                        self._connection.rollback()
                        return False
                self._connection.execute(
                    """
                    INSERT INTO scheduler_leader_lease (lease_name, owner_id, acquired_at, expires_at)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT(lease_name) DO UPDATE SET
                        owner_id = excluded.owner_id,
                        acquired_at = excluded.acquired_at,
                        expires_at = excluded.expires_at
                    """,
                    ("scheduler", owner_id, normalized.isoformat(), expires.isoformat()),
                )
                self._connection.commit()
                return True
            except Exception:
                self._connection.rollback()
                raise

    def release(self, owner_id: str) -> None:
        with self._lock, self._connection:
            self._connection.execute(
                "DELETE FROM scheduler_leader_lease WHERE lease_name = ? AND owner_id = ?",
                ("scheduler", owner_id),
            )

    def close(self) -> None:
        with self._lock:
            self._connection.close()


@dataclass(frozen=True)
class SchedulerRun:
    evaluated: int
    dispatched: int


class ManualRunProcessor:
    def __init__(self, schedules, requests, dispatcher, states=None, limit: int = 100) -> None:
        self._schedules = schedules
        self._requests = requests
        self._dispatcher = dispatcher
        self._states = states
        self._limit = limit

    def run_once(self, at: datetime) -> int:
        dispatched = 0
        for request in self._requests.pending(self._limit):
            if not self._requests.claim(request.request_id):
                continue
            reservation_id = None
            try:
                scheduled = self._schedules.get(request.project_id, request.job_id)
                if not scheduled.job.enabled:
                    self._requests.reject(request.request_id)
                    continue
                if scheduled.dependencies and self._states is None:
                    self._requests.release(request.request_id)
                    continue
                if self._states is not None:
                    state = self._states.current_state()
                    if not MasterScheduler.dependencies_ready(scheduled, at, state):
                        self._requests.release(request.request_id)
                        continue
                    maximum = scheduled.job.launch_spec.resources.max_concurrent
                    running = state.running_jobs.get((request.project_id, request.job_id), 0)
                    if maximum is not None and running >= maximum:
                        self._requests.release(request.request_id)
                        continue
                    if scheduled.global_resource:
                        reservation_id = "manual:{}".format(request.request_id)
                        if not self._states.claim_resource(
                            scheduled.global_resource.resource,
                            scheduled.global_resource.amount,
                            reservation_id,
                            request.project_id,
                            request.job_id,
                        ):
                            self._requests.release(request.request_id)
                            continue
                key = "artio-orchestra-manual-run:{}".format(request.request_id)
                work = build_work_dispatch(
                    scheduled,
                    at,
                    scheduled_trigger_type(scheduled),
                    {
                        **(MasterScheduler.inherited_parameters(scheduled, state) if self._states is not None else {}),
                        "trigger_source": "MANUAL",
                        "request_id": request.request_id,
                        "requested_by": request.requested_by,
                        # Run parameters travel as trigger details, prefixed;
                        # the Agent turns them into ARTIO_ORCHESTRA_PARAM_* for the job.
                        **{
                            "param." + name: value
                            for name, value in dict(getattr(request, "parameters", {}) or {}).items()
                        },
                    },
                    message_id=str(uuid5(NAMESPACE_URL, key + ":message")),
                    correlation_id=str(uuid5(NAMESPACE_URL, key + ":correlation")),
                    source="master.manual-runs",
                )
                resolved = self._dispatcher.dispatch(work)
                if reservation_id is not None:
                    self._states.confirm_resource(reservation_id, resolved.envelope.message_id)
                record_dispatch = getattr(self._states, "record_dispatch", None)
                if record_dispatch is not None:
                    record_dispatch(request.project_id, request.job_id, resolved.envelope.message_id, resolved.envelope.timestamp)
                self._requests.complete(
                    request.request_id,
                    resolved.envelope.message_id,
                    resolved.envelope.correlation_id,
                )
                dispatched += 1
            except KeyError:
                if reservation_id is not None:
                    self._states.release_resource(reservation_id)
                self._requests.reject(request.request_id)
            except Exception:
                if reservation_id is not None:
                    self._states.release_resource(reservation_id)
                self._requests.release(request.request_id)
                raise
        return dispatched


class SchedulerLoop:
    def __init__(
        self,
        scheduler: MasterScheduler,
        schedules: ScheduleSource,
        states: SchedulerStateSource,
        ledger: DispatchLedger,
        manual_runs=None,
        dispatch_publisher=None,
        max_catchup_dispatches: int = 100,
        max_catchup_minutes: int = 10080,
        sla_escalation: Optional["SlaEscalationPort"] = None,
    ) -> None:
        self._scheduler = scheduler
        self._schedules = schedules
        self._states = states
        self._ledger = ledger
        self._manual_runs = manual_runs
        self._dispatch_publisher = dispatch_publisher
        if max_catchup_dispatches < 1 or max_catchup_minutes < 1:
            raise ValueError("catch-up limits must be positive")
        self._max_catchup_dispatches = max_catchup_dispatches
        self._max_catchup_minutes = max_catchup_minutes
        self._sla_escalation = sla_escalation

    def run_once(self, at: datetime) -> SchedulerRun:
        if at.tzinfo is None:
            raise ValueError("scheduler evaluation time must be timezone-aware")
        if self._dispatch_publisher is not None:
            self._dispatch_publisher.run_once(at)
        state = self._states.current_state()
        evaluated = 0
        dispatched = self._manual_runs.run_once(at) if self._manual_runs is not None else 0
        consumed_events = set()
        current = at.astimezone(timezone.utc).replace(second=0, microsecond=0)
        schedules = list(self._schedules.scheduled_jobs())
        # Group membership comes from the schedules themselves, so it is
        # resolved here and handed to the scheduler as part of world state.
        state = replace(state, group_members=_group_members(schedules))
        # Higher-priority jobs claim resources and dispatch slots first;
        # the stable sort preserves registration order within a priority.
        schedules.sort(key=lambda scheduled: -scheduled.job.priority)
        for scheduled in schedules:
            evaluated += 1
            job = scheduled.job
            if (
                self._sla_escalation is not None
                and scheduled.must_complete_by is not None
                and state.running_jobs.get((job.project_id, job.job_id), 0) > 0
            ):
                self._sla_escalation.sla_deadline_breached(
                    scheduled, scheduled.must_complete_by, at
                )
            slots, cursor_target = self._evaluation_slots(scheduled, current, state)
            for slot in slots:
                settled, was_dispatched = self._dispatch_slot(scheduled, slot, state)
                if was_dispatched:
                    dispatched += 1
                    for trigger in scheduled.event_triggers:
                        consumed_events.add((job.project_id, trigger.event_key))
                if not settled and scheduled.misfire_policy is not MisfirePolicy.SKIP:
                    cursor_target = slot - timedelta(minutes=1)
                    break
            if scheduled.time_trigger:
                self._ledger.advance(job.project_id, job.job_id, cursor_target)
        consume = getattr(self._states, "consume_event", None)
        if consume is not None:
            for project_id, event_key in consumed_events:
                consume(project_id, event_key)
        if self._dispatch_publisher is not None:
            self._dispatch_publisher.run_once(at)
        return SchedulerRun(evaluated=evaluated, dispatched=dispatched)

    def _dispatch_slot(
        self,
        scheduled: ScheduledJob,
        slot: datetime,
        state: SchedulerState,
    ) -> Tuple[bool, bool]:
        readiness = self._scheduler.evaluate(scheduled, slot, state)
        job = scheduled.job
        if not readiness.ready:
            if (
                "job-disabled" in readiness.reasons
                and scheduled.misfire_policy is MisfirePolicy.SKIP
            ):
                # A disabled job does not run for what happened while it
                # was disabled: the slot is settled as skipped, so enabling
                # the job later is not a request to catch up. Without this
                # a job that is only downstream of others keeps the slot of
                # its dependencies' last completion, and fires the moment
                # it is enabled — an ETL job switched off for a day ran on
                # yesterday's feed the instant it was switched back on.
                skip = getattr(self._ledger, "skip", None)
                if skip is not None:
                    skip(job.project_id, job.job_id, slot)
                    return True, False
            return False, False
        if not self._ledger.claim(job.project_id, job.job_id, slot):
            return True, False
        reservation_id = None
        try:
            if scheduled.global_resource:
                claim_resource = getattr(self._states, "claim_resource", None)
                if claim_resource is not None:
                    reservation_id = "{}:{}:{}".format(
                        job.project_id,
                        job.job_id,
                        slot.astimezone(timezone.utc).replace(second=0, microsecond=0).isoformat(),
                    )
                    if not claim_resource(
                        scheduled.global_resource.resource,
                        scheduled.global_resource.amount,
                        reservation_id,
                        job.project_id,
                        job.job_id,
                    ):
                        self._ledger.release(job.project_id, job.job_id, slot)
                        return False, False
            work = self._scheduler.dispatch_if_ready(scheduled, slot, state)
            if work is None:
                self._ledger.release(job.project_id, job.job_id, slot)
                return False, False
            if reservation_id is not None:
                self._states.confirm_resource(reservation_id, work.envelope.message_id)
            self._ledger.complete(job.project_id, job.job_id, slot, work)
            record_dispatch = getattr(self._states, "record_dispatch", None)
            if record_dispatch is not None:
                record_dispatch(job.project_id, job.job_id, work.envelope.message_id, work.envelope.timestamp)
            return True, True
        except Exception:
            if reservation_id is not None:
                self._states.release_resource(reservation_id)
            self._ledger.release(job.project_id, job.job_id, slot)
            raise

    def _evaluation_slots(
        self,
        scheduled: ScheduledJob,
        current: datetime,
        state: Optional[SchedulerState] = None,
    ) -> Tuple[List[datetime], datetime]:
        if scheduled.time_trigger is None:
            if scheduled.dependencies and not scheduled.local_trigger_details.get("watch_path"):
                # A job that is only downstream of others runs once for each
                # completion of what it waits for: its slot is the moment
                # the latest of its dependencies last finished, and the
                # ledger's claim on that slot is what makes it once. Nothing
                # to wait on yet means nothing to run yet.
                slot = self._dependency_slot(scheduled, state)
                return ([slot] if slot is not None else []), current
            return [current], current
        job = scheduled.job
        previous = self._ledger.last_evaluated(job.project_id, job.job_id)
        if previous is None:
            slots = [current] if self._scheduler.is_time_ready(scheduled.time_trigger, current) else []
            return slots, current
        start = previous + timedelta(minutes=1)
        earliest = current - timedelta(minutes=self._max_catchup_minutes)
        if start < earliest:
            start = earliest
        if start > current:
            return [], previous
        if scheduled.misfire_policy is MisfirePolicy.SKIP:
            slots = [current] if self._scheduler.is_time_ready(scheduled.time_trigger, current) else []
            return slots, current
        due = self._matching_slots(scheduled.time_trigger, start, current)
        if scheduled.misfire_policy is MisfirePolicy.RUN_ONCE:
            return due[-1:] if due else [], current
        selected = due[: self._max_catchup_dispatches]
        target = selected[-1] if len(due) > len(selected) else current
        return selected, target

    def _dependency_slot(
        self, scheduled: ScheduledJob, state: Optional[SchedulerState] = None
    ) -> Optional[datetime]:
        """The slot of a job that only waits for others: the moment the last
        of them finished, once EVERY one of them has finished since this job
        itself last ran, and all of them agree on the parameters they carry.
        One dependency completing again is not the day starting again — a
        summary that waits for the card feed and the dimension must not run
        when the dimension alone is rebuilt, and the estate must not move on
        because one of two gold tables did, nor because the other was re-run
        for a different day.
        """
        # The pass's own snapshot, the one its conditions are checked against.
        # Reading the state again here let a dependency's newer outcome (the
        # card feed starting again for today) make a slot whose SUCCESS
        # condition was then checked against yesterday's outcome: the estate
        # moved on, and stopped the vault, while the feed was still reading.
        if state is None:
            state = self._states.current_state()
        own = state.outcome_times.get((scheduled.job.project_id, scheduled.job.job_id))
        latest = None
        agreed: Dict[str, str] = {}
        for dependency in scheduled.dependencies:
            if dependency.group_id or dependency.named_token or not dependency.job_id:
                continue
            project_id = dependency.project_id or scheduled.job.project_id
            at = state.outcome_times.get((project_id, dependency.job_id))
            if at is None:
                return None
            if state.outcomes.get((project_id, dependency.job_id)) is OutcomeStatus.RUNNING:
                # Started, not finished: its start is no completion to run after.
                return None
            if own is not None and at <= own:
                # This dependency has not completed since the job last ran.
                return None
            # The dependencies must be for the same run of the business,
            # and the parameters that identify one are what say so: an
            # aggregation re-run by hand for yesterday, and the feed that
            # has just completed for today, are each newer than the
            # estate's last close — and the estate must still not close on
            # them. Only the identity parameters are compared: two feeds
            # released by two control files differ on who sent them and
            # what the note said, and are the same day all the same.
            outputs = state.outcome_outputs.get((project_id, dependency.job_id), {})
            for name in run_identity_parameters():
                key = "param." + name
                if key not in outputs:
                    continue
                if key in agreed and agreed[key] != outputs[key]:
                    return None
                agreed[key] = outputs[key]
            if latest is None or at > latest:
                latest = at
        return latest

    def _matching_slots(
        self,
        trigger: TimeTrigger,
        start: datetime,
        current: datetime,
    ) -> List[datetime]:
        """Return trigger-matching minutes in ``[start, current]``.

        Cron triggers jump directly between matches instead of probing every
        elapsed minute; each candidate still passes the full readiness check
        (months, weekdays, run times, calendars) so results are identical to
        a minute-by-minute scan.
        """
        if trigger.cron:
            zone = ZoneInfo(trigger.time_zone)
            limit = current.astimezone(zone)
            due = []
            seen = set()
            if self._scheduler.is_time_ready(trigger, start):
                due.append(start)
                seen.add(start.replace(second=0, microsecond=0))
            matches = croniter(trigger.cron, start.astimezone(zone))
            while True:
                candidate = matches.get_next(datetime)
                if candidate > limit:
                    break
                key = candidate.replace(second=0, microsecond=0)
                if key in seen:
                    continue
                if self._scheduler.is_time_ready(trigger, candidate):
                    due.append(candidate)
                    seen.add(key)
            return due
        due = []
        candidate = start
        while candidate <= current:
            if self._scheduler.is_time_ready(trigger, candidate):
                due.append(candidate)
            candidate += timedelta(minutes=1)
        return due
