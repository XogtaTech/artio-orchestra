import logging
from dataclasses import dataclass, replace
from datetime import datetime, timedelta, timezone
from threading import RLock
import os
from typing import Dict, Iterable, List, Optional, Protocol, Sequence, Tuple
from uuid import NAMESPACE_URL, uuid5
from zoneinfo import ZoneInfo

from croniter import croniter

from artio_orchestra_core import MisfirePolicy, OutcomeStatus, WorkDispatch
from artio_orchestra_master.scheduler import MasterScheduler, ScheduledJob, SchedulerState, TimeTrigger, build_work_dispatch, scheduled_trigger_type
from artio_orchestra_master.dispatch_outbox import DuplicateDispatchError
from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component
from artio_orchestra_master.scheduler_partitions import FALLBACK_UNIT

LOGGER = logging.getLogger(__name__)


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
        # deduplicate on notification_id (ON CONFLICT DO NOTHING).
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


class PostgresDispatchLedger:
    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "dispatch-ledger")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def claim(self, project_id: str, job_id: str, slot: datetime, lease_seconds: int = 60) -> bool:
        normalized = self._normalize(slot)
        claimed_at = datetime.now(timezone.utc)
        expired = claimed_at - timedelta(seconds=lease_seconds)
        # One statement, so one round trip and atomic on its own: a slot is
        # claimed when it is new, or when an earlier claim on it is still
        # CLAIMED and its lease has run out; never when it was skipped or has
        # been dispatched. The row's primary key is what keeps two schedulers
        # from both claiming it, so no Master-wide lock is taken.
        with self._lock:
            row = self._connection.execute_atomic(
                """
                WITH claimed AS (
                    INSERT INTO scheduler_dispatches (
                        project_id, job_id, slot, status, claimed_at
                    )
                    SELECT %s, %s, %s, 'CLAIMED', %s
                    WHERE NOT EXISTS (
                        SELECT 1 FROM scheduler_skipped_slots
                        WHERE project_id = %s AND job_id = %s AND slot = %s
                    )
                    ON CONFLICT (project_id, job_id, slot) DO UPDATE
                        SET claimed_at = EXCLUDED.claimed_at
                        WHERE scheduler_dispatches.status = 'CLAIMED'
                          AND scheduler_dispatches.claimed_at <= %s
                    RETURNING 1
                )
                SELECT count(*) FROM claimed
                """,
                (
                    project_id, job_id, normalized, claimed_at.isoformat(),
                    project_id, job_id, normalized,
                    expired.isoformat(),
                ),
            ).fetchone()
        return row[0] == 1

    def skip(self, project_id: str, job_id: str, slot: datetime) -> None:
        """Settle a slot without dispatching it: the job was disabled when it
        came due. The row keeps a later claim from firing it."""
        normalized = self._normalize(slot)
        with self._lock:
            self._connection.execute_atomic(
                """
                INSERT INTO scheduler_skipped_slots (
                    project_id, job_id, slot, skipped_at
                ) VALUES (%s, %s, %s, %s)
                ON CONFLICT DO NOTHING
                """,
                (project_id, job_id, normalized, datetime.now(timezone.utc).isoformat()),
            )

    def complete(self, project_id: str, job_id: str, slot: datetime, work: WorkDispatch) -> None:
        normalized = self._normalize(slot)
        with self._lock:
            cursor = self._connection.execute_atomic(
                """
                UPDATE scheduler_dispatches
                SET status = 'DISPATCHED', message_id = %s, dispatched_at = %s
                WHERE project_id = %s AND job_id = %s AND slot = %s AND status = 'CLAIMED'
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
        with self._lock:
            self._connection.execute_atomic(
                """
                DELETE FROM scheduler_dispatches
                WHERE project_id = %s AND job_id = %s AND slot = %s AND status = 'CLAIMED'
                """,
                (project_id, job_id, self._normalize(slot)),
            )

    def last_evaluated(self, project_id: str, job_id: str) -> Optional[datetime]:
        with self._lock:
            row = self._connection.execute_atomic(
                """
                SELECT last_evaluated FROM scheduler_cursors
                WHERE project_id = %s AND job_id = %s
                """,
                (project_id, job_id),
            ).fetchone()
        return datetime.fromisoformat(row[0]) if row is not None else None

    def last_evaluated_many(
        self, keys: Iterable[Tuple[str, str]]
    ) -> Dict[Tuple[str, str], datetime]:
        """Every listed job's cursor in one query: a pass reads them all at
        its start rather than one round trip per job."""
        keys = list(keys)
        if not keys:
            return {}
        with self._lock:
            rows = self._connection.execute_atomic(
                """
                SELECT c.project_id, c.job_id, c.last_evaluated
                FROM scheduler_cursors c
                JOIN unnest(%s::text[], %s::text[]) AS k(project_id, job_id)
                  ON c.project_id = k.project_id AND c.job_id = k.job_id
                """,
                ([project for project, _ in keys], [job for _, job in keys]),
            ).fetchall()
        return {(row[0], row[1]): datetime.fromisoformat(row[2]) for row in rows}

    def advance(self, project_id: str, job_id: str, slot: datetime) -> None:
        self.advance_many([(project_id, job_id, slot)])

    def advance_many(self, cursors: Iterable[Tuple[str, str, datetime]]) -> None:
        """Move many jobs' cursors in one statement. A cursor only moves
        forward, and a slot it has passed is still guarded by its claim, so
        writing them together at the end of a pass loses nothing: a pass
        that stops early leaves the cursors behind, and the next one finds
        those slots already claimed."""
        cursors = list(cursors)
        if not cursors:
            return
        with self._lock:
            self._connection.execute_atomic(
                """
                INSERT INTO scheduler_cursors (project_id, job_id, last_evaluated)
                SELECT DISTINCT ON (project_id, job_id) project_id, job_id, last_evaluated
                FROM unnest(%s::text[], %s::text[], %s::text[])
                     AS c(project_id, job_id, last_evaluated)
                ORDER BY project_id, job_id, last_evaluated DESC
                ON CONFLICT(project_id, job_id) DO UPDATE SET
                    last_evaluated = excluded.last_evaluated
                WHERE excluded.last_evaluated > scheduler_cursors.last_evaluated
                """,
                (
                    [project for project, _, _ in cursors],
                    [job for _, job, _ in cursors],
                    [self._normalize(slot) for _, _, slot in cursors],
                ),
            )

    # A slot's row is what keeps the slot from being dispatched again, so an
    # old one goes only when no evaluation can come back to it. Two can: a
    # time trigger catches up from its cursor, so a slot the cursor has not
    # passed stays; and a job that waits for others is evaluated at the moment
    # they last finished, however long ago that was, so each job's newest slot
    # stays.

    def purge_dispatches(self, before: datetime, limit: int = 1000) -> int:
        """Remove old dispatched slots that no evaluation can return to."""
        return self._purge(
            """
                DELETE FROM scheduler_dispatches
                WHERE ctid = ANY (ARRAY(
                    SELECT old.ctid FROM scheduler_dispatches old
                    WHERE old.slot < %s
                      AND EXISTS (
                          SELECT 1 FROM scheduler_dispatches newer
                          WHERE newer.project_id = old.project_id AND newer.job_id = old.job_id
                            AND newer.slot > old.slot
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM scheduler_cursors c
                          WHERE c.project_id = old.project_id AND c.job_id = old.job_id
                            AND c.last_evaluated < old.slot
                      )
                    ORDER BY old.slot ASC
                    LIMIT %s
                    FOR UPDATE OF old SKIP LOCKED
                ))
                """,
            before, limit,
        )

    def purge_skipped(self, before: datetime, limit: int = 1000) -> int:
        """Remove old skipped slots that no evaluation can return to."""
        return self._purge(
            """
                DELETE FROM scheduler_skipped_slots
                WHERE ctid = ANY (ARRAY(
                    SELECT old.ctid FROM scheduler_skipped_slots old
                    WHERE old.slot < %s
                      AND EXISTS (
                          SELECT 1 FROM scheduler_skipped_slots newer
                          WHERE newer.project_id = old.project_id AND newer.job_id = old.job_id
                            AND newer.slot > old.slot
                      )
                      AND NOT EXISTS (
                          SELECT 1 FROM scheduler_cursors c
                          WHERE c.project_id = old.project_id AND c.job_id = old.job_id
                            AND c.last_evaluated < old.slot
                      )
                    ORDER BY old.slot ASC
                    LIMIT %s
                    FOR UPDATE OF old SKIP LOCKED
                ))
                """,
            before, limit,
        )

    def _purge(self, statement: str, before: datetime, limit: int) -> int:
        if before.tzinfo is None:
            raise ValueError("retention cutoff must be timezone-aware")
        if limit < 1:
            raise ValueError("retention purge limit must be positive")
        with self._lock:
            return self._connection.execute_atomic(
                statement, (before.astimezone(timezone.utc).isoformat(), limit)
            ).rowcount

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    @staticmethod
    def _normalize(slot: datetime) -> str:
        if slot.tzinfo is None:
            raise ValueError("scheduler slot must be timezone-aware")
        return slot.astimezone(timezone.utc).replace(second=0, microsecond=0).isoformat()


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

    def run_once(
        self,
        at: datetime,
        jobs: Optional[Sequence[Tuple[str, str]]] = None,
        known: Optional[Sequence[Tuple[str, str]]] = None,
    ) -> int:
        """Dispatch pending run requests; with ``jobs``, only those for the
        jobs this scheduler replica holds (see PostgresRunRequestStore.pending)."""
        dispatched = 0
        pending = (
            self._requests.pending(self._limit)
            if jobs is None
            else self._requests.pending(self._limit, jobs=jobs, known=known)
        )
        for request in pending:
            if not self._requests.claim(request.request_id):
                continue
            reservation_id = None
            try:
                scheduled = self._schedules.get(request.project_id, request.job_id)
                if not scheduled.job.enabled:
                    self._requests.reject(request.request_id)
                    continue
                if scheduled.local_trigger_details.get("watch_path"):
                    # The API refuses these; a FORCE_DOWNSTREAM action or a
                    # compensating job can still name one.
                    LOGGER.warning(
                        "run request %s for job %s/%s is rejected: the job runs when a file arrives",
                        request.request_id, request.project_id, request.job_id)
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
                try:
                    resolved = self._dispatcher.dispatch(work)
                except DuplicateDispatchError:
                    # The message ID comes from the request ID, so this
                    # request was already dispatched: by this scheduler
                    # before a crash cut it short of recording that, or by
                    # another during a hand-over. Record it as dispatched
                    # rather than stopping the scheduler; sending it again
                    # would run the job twice.
                    resolved = work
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
        self._cursors: Optional[Dict[Tuple[str, str], datetime]] = None

    def run_once(self, at: datetime, assignment=None) -> SchedulerRun:
        """One pass over the due work.

        With an ``assignment`` (a SchedulerAssignment) the pass evaluates
        only the jobs, and the run requests, of the scheduling units this
        replica holds. Without one it evaluates everything, as a single
        scheduler does.
        """
        if at.tzinfo is None:
            raise ValueError("scheduler evaluation time must be timezone-aware")
        # The outbox publisher runs in every replica rather than under the
        # coordinator lease: it claims each record under a lease before
        # sending it, so concurrent publishers never send one record twice
        # (short of a lease expiring mid-send, as with one publisher across
        # a restart), and publishing keeps pace with the replicas producing.
        if self._dispatch_publisher is not None:
            self._dispatch_publisher.run_once(at)
        state = self._states.current_state()
        evaluated = 0
        schedules = list(self._schedules.scheduled_jobs())
        # Group membership comes from the schedules themselves, so it is
        # resolved here and handed to the scheduler as part of world state.
        # From all of them: a group's members may sit in other units.
        state = replace(state, group_members=_group_members(schedules))
        unit_states = None
        if assignment is not None:
            dispatched = self._manual_runs_for(at, assignment, schedules)
            schedules = [scheduled for scheduled in schedules if assignment.holds(scheduled)]
            unit_states = self._unit_states(state, assignment, at)
        else:
            dispatched = self._manual_runs.run_once(at) if self._manual_runs is not None else 0
        consumed_events = set()
        current = at.astimezone(timezone.utc).replace(second=0, microsecond=0)
        # Higher-priority jobs claim resources and dispatch slots first;
        # the stable sort preserves registration order within a priority.
        schedules.sort(key=lambda scheduled: -scheduled.job.priority)
        # Every cursor is read in one query and every advance written in one
        # statement at the end: per job, these were two of the four database
        # round trips a pass spent, and nothing between them depends on the
        # cursors' stored values.
        self._cursors = self._read_cursors(schedules)
        advances: List[Tuple[str, str, datetime]] = []
        try:
            for scheduled in schedules:
                evaluated += 1
                job_state = (
                    unit_states.get(assignment.unit_of(scheduled), state)
                    if unit_states else state
                )
                dispatched += self._evaluate(scheduled, current, job_state, at, consumed_events, advances)
        finally:
            self._write_cursors(advances)
            self._cursors = None
        consume = getattr(self._states, "consume_event", None)
        if consume is not None:
            for project_id, event_key in consumed_events:
                if assignment is None:
                    consume(project_id, event_key)
                else:
                    consume(
                        project_id,
                        event_key,
                        units=sorted(assignment.held),
                        visible_since=at - assignment.event_visibility,
                    )
        if self._dispatch_publisher is not None:
            self._dispatch_publisher.run_once(at)
        return SchedulerRun(evaluated=evaluated, dispatched=dispatched)

    def _manual_runs_for(self, at: datetime, assignment, schedules) -> int:
        """Run requests for the jobs this replica holds, and, when it holds
        the fallback unit, for jobs no schedule knows, which it rejects."""
        if self._manual_runs is None or not assignment.held:
            return 0
        owned = [
            (scheduled.job.project_id, scheduled.job.job_id)
            for scheduled in schedules if assignment.holds(scheduled)
        ]
        known = (
            [(scheduled.job.project_id, scheduled.job.job_id) for scheduled in schedules]
            if FALLBACK_UNIT in assignment.held else None
        )
        return self._manual_runs.run_once(at, jobs=owned, known=known)

    def _unit_states(self, state: SchedulerState, assignment, at: datetime) -> Dict[str, SchedulerState]:
        """Each held unit's view of the events: what nobody has consumed,
        plus what another unit consumed recently and this one has not yet
        (see PostgresSchedulerStateStore.unit_events)."""
        unit_events = getattr(self._states, "unit_events", None)
        if unit_events is None or not assignment.held:
            return {}
        recent = unit_events(sorted(assignment.held), at - assignment.event_visibility)
        return {
            unit: replace(state, project_events=state.project_events | events)
            for unit, events in recent.items()
        }

    def _read_cursors(self, schedules) -> Optional[Dict[Tuple[str, str], datetime]]:
        many = getattr(self._ledger, "last_evaluated_many", None)
        if many is None:
            return None
        return many(
            (scheduled.job.project_id, scheduled.job.job_id)
            for scheduled in schedules if scheduled.time_trigger
        )

    def _write_cursors(self, advances: List[Tuple[str, str, datetime]]) -> None:
        if not advances:
            return
        many = getattr(self._ledger, "advance_many", None)
        if many is not None:
            many(advances)
            return
        for project_id, job_id, slot in advances:
            self._ledger.advance(project_id, job_id, slot)

    def _last_evaluated(self, project_id: str, job_id: str) -> Optional[datetime]:
        if self._cursors is not None:
            return self._cursors.get((project_id, job_id))
        return self._ledger.last_evaluated(project_id, job_id)

    def _evaluate(self, scheduled, current, state, at, consumed_events, advances) -> int:
        dispatched = 0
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
            advances.append((job.project_id, job.job_id, cursor_target))
        return dispatched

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
        previous = self._last_evaluated(job.project_id, job.job_id)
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
            if state.outcomes.get((project_id, dependency.job_id)) in (
                OutcomeStatus.RUNNING, OutcomeStatus.COMMITTED_PENDING,
            ):
                # Started, not finished: its start is no completion to run
                # after. A run whose data committed and whose evidence is
                # still pending has not finished either.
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
