"""Scheduling partitioned by Agent: units, leases, and what a pass evaluates."""

from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone
from threading import Lock

import pytest

from artio_orchestra_calendar import CalendarRegistry
from artio_orchestra_core import ExecutionMode, LaunchSpec, RuntimeType
from artio_orchestra_master.registry import JobDefinition
from artio_orchestra_master.run_requests import PostgresRunRequestStore, RunRequest
from artio_orchestra_master.scheduler import EventTrigger, MasterScheduler, ScheduledJob, TimeTrigger
from artio_orchestra_master.scheduler_loop import ManualRunProcessor, PostgresDispatchLedger, SchedulerLoop
from artio_orchestra_master.scheduler_partitions import (
    COORDINATOR_LEASE,
    FALLBACK_UNIT,
    AgentGroup,
    PostgresAgentGroupStore,
    PostgresSchedulerLeases,
    SchedulerAssignment,
    SchedulerPartitioner,
    SchedulingUnitSource,
    compute_units,
)
from artio_orchestra_master.state_store import PostgresSchedulerStateStore


AT = datetime(2026, 12, 5, 9, 0, tzinfo=timezone.utc)


# ── units ────────────────────────────────────────────────────────────────────

def test_every_agent_is_its_own_unit_by_default() -> None:
    units = compute_units([], {"finance-prod": ["agent-a"], "risk-prod": ["agent-b"]})

    assert units.unit_of("finance-prod") == "agent:agent-a"
    assert units.unit_of("risk-prod") == "agent:agent-b"
    assert units.ids == ("agent:agent-a", "agent:agent-b", FALLBACK_UNIT)


def test_an_explicit_group_is_one_unit_named_after_it() -> None:
    units = compute_units(
        [AgentGroup("small-sites", "finance", ("agent-a", "agent-b"))],
        {"finance-prod": ["agent-a"], "risk-prod": ["agent-b"], "ops": ["agent-c"]},
    )

    assert units.unit_of("finance-prod") == units.unit_of("risk-prod") == "group:small-sites"
    assert units.unit_of("ops") == "agent:agent-c"


def test_failover_agents_of_one_environment_are_merged_automatically() -> None:
    units = compute_units(
        [],
        {"finance-prod": ["agent-b", "agent-a"], "finance-dr": ["agent-a"], "risk": ["agent-c"]},
    )

    # Both environments reach agent-a, so all of their jobs share one unit.
    assert units.unit_of("finance-prod") == units.unit_of("finance-dr") == "agents:agent-a,agent-b"
    assert units.unit_of("risk") == "agent:agent-c"


def test_failover_joining_two_groups_takes_the_smallest_group_name() -> None:
    units = compute_units(
        [AgentGroup("zeta", "finance", ("agent-a",)), AgentGroup("alpha", "risk", ("agent-b",))],
        {"shared": ["agent-a", "agent-b"]},
    )

    assert units.unit_of("shared") == "group:alpha"
    assert units.ids == (FALLBACK_UNIT, "group:alpha")


def test_unknown_or_agentless_environments_fall_back() -> None:
    units = compute_units([], {"finance-prod": ["agent-a"], "orphan": []})

    assert units.unit_of("nowhere") == FALLBACK_UNIT
    assert units.unit_of("orphan") == FALLBACK_UNIT
    # A unit with no environment has no jobs and takes no lease.
    assert compute_units([AgentGroup("idle", "finance", ("agent-z",))], {}).ids == (FALLBACK_UNIT,)


def test_unit_ids_do_not_depend_on_input_order() -> None:
    groups = [AgentGroup("g1", "p", ("a", "b")), AgentGroup("g2", "p", ("x",))]
    environments = {"e1": ["b", "c"], "e2": ["y", "z"], "e3": ["x"]}
    forward = compute_units(groups, environments)
    backward = compute_units(
        list(reversed(groups)),
        {key: list(reversed(value)) for key, value in reversed(list(environments.items()))},
    )

    assert forward == backward
    assert forward.ids == ("agents:y,z", "fallback", "group:g1", "group:g2")


def test_an_agent_in_two_groups_is_rejected() -> None:
    with pytest.raises(ValueError, match="agent-a is in two agent groups"):
        compute_units(
            [AgentGroup("one", "p", ("agent-a",)), AgentGroup("two", "p", ("agent-a", "agent-b"))],
            {},
        )


def test_agent_group_store_round_trips_and_rejects_a_second_group(postgres_dsn) -> None:
    store = PostgresAgentGroupStore(postgres_dsn)
    created = store.create(AgentGroup("small-sites", "finance", ("agent-b", "agent-a")))

    assert created == AgentGroup("small-sites", "finance", ("agent-b", "agent-a"), 1)
    with pytest.raises(ValueError, match="agent agent-a already belongs to an agent group"):
        store.create(AgentGroup("other", "risk", ("agent-a",)))
    with pytest.raises(ValueError, match="already exists"):
        store.create(AgentGroup("small-sites", "finance", ("agent-c",)))
    assert store.list_all() == [created]

    updated = store.update(AgentGroup("small-sites", "finance", ("agent-c",)), expected_version=1)
    assert updated.version == 2 and updated.agents == ("agent-c",)
    # agent-a was freed by the update, so another group may now take it.
    store.create(AgentGroup("other", "risk", ("agent-a",)))
    with pytest.raises(ValueError, match="version conflict"):
        store.update(AgentGroup("small-sites", "finance", ("agent-d",)), expected_version=1)
    with pytest.raises(KeyError):
        store.get("risk", "small-sites")

    store.delete("finance", "small-sites", expected_version=2)
    assert store.list_for_project("finance") == []
    store.close()


# ── leases ───────────────────────────────────────────────────────────────────

UNITS = ["agent:a", "agent:b", "agent:c", "agent:d", "agent:e", "agent:f", FALLBACK_UNIT]


def settle(replicas, at, units=UNITS, passes=4):
    """Run every replica's balance a few passes in turn, as their loops would."""
    result = {}
    for step in range(passes):
        for name, leases in replicas.items():
            result[name] = leases.balance(name, at + timedelta(seconds=step), units, 60)
    return result


def assert_partitioned(result, units=UNITS):
    held = [unit for assignment in result.values() for unit in assignment.units]
    assert sorted(held) == sorted(units), "every unit held exactly once"
    assert sum(1 for assignment in result.values() if assignment.coordinator) == 1


def test_one_replica_holds_every_unit_and_the_coordinator(postgres_dsn) -> None:
    result = settle({"replica-a": PostgresSchedulerLeases(postgres_dsn)}, AT, passes=1)

    assert result["replica-a"].units == frozenset(UNITS)
    assert result["replica-a"].coordinator


@pytest.mark.parametrize("count, shares", [(2, [4, 3]), (3, [3, 2, 2])])
def test_replicas_converge_to_a_fair_split(postgres_dsn, count, shares) -> None:
    replicas = {"replica-{}".format(index): PostgresSchedulerLeases(postgres_dsn) for index in range(count)}

    result = settle(replicas, AT)

    assert_partitioned(result)
    assert sorted((len(item.units) for item in result.values()), reverse=True) == shares
    # Settled means settled: further passes move nothing.
    again = settle(replicas, AT + timedelta(seconds=10), passes=2)
    assert {name: item.units for name, item in again.items()} == {
        name: item.units for name, item in result.items()
    }


def test_a_new_replica_gets_a_share(postgres_dsn) -> None:
    replicas = {"replica-a": PostgresSchedulerLeases(postgres_dsn)}
    assert len(settle(replicas, AT)["replica-a"].units) == len(UNITS)

    replicas["replica-b"] = PostgresSchedulerLeases(postgres_dsn)
    result = settle(replicas, AT + timedelta(seconds=15))

    assert_partitioned(result)
    assert sorted(len(item.units) for item in result.values()) == [3, 4]


def test_a_dead_replicas_units_are_taken_over_after_expiry(postgres_dsn) -> None:
    replicas = {name: PostgresSchedulerLeases(postgres_dsn) for name in ("replica-a", "replica-b")}
    settled = settle(replicas, AT)
    survivor = replicas["replica-a"]
    orphaned = settled["replica-b"].units

    # replica-b stops renewing. Its leases still have most of a minute to run.
    before_expiry = survivor.balance("replica-a", AT + timedelta(seconds=30), UNITS, 60)
    assert before_expiry.units == settled["replica-a"].units
    assert not before_expiry.units & orphaned

    after_expiry = survivor.balance("replica-a", AT + timedelta(seconds=64), UNITS, 60)
    assert after_expiry.units == frozenset(UNITS)
    assert after_expiry.coordinator


def test_a_replica_that_shuts_down_hands_its_units_over_at_once(postgres_dsn) -> None:
    replicas = {name: PostgresSchedulerLeases(postgres_dsn) for name in ("replica-a", "replica-b")}
    settle(replicas, AT)

    replicas["replica-b"].release("replica-b")

    assert replicas["replica-a"].balance("replica-a", AT + timedelta(seconds=5), UNITS, 60).units == frozenset(UNITS)


def test_given_up_units_are_evaluated_once_more_by_the_replica_giving_them_up(postgres_dsn) -> None:
    first = PostgresSchedulerLeases(postgres_dsn)
    second = PostgresSchedulerLeases(postgres_dsn)
    assert first.balance("replica-a", AT, UNITS, 60).units == frozenset(UNITS)
    second.balance("replica-b", AT, UNITS, 60)  # heartbeat; nothing is free yet

    handing_over = first.balance("replica-a", AT + timedelta(seconds=1), UNITS, 60)
    taking = second.balance("replica-b", AT + timedelta(seconds=2), UNITS, 60)
    settled = first.balance("replica-a", AT + timedelta(seconds=3), UNITS, 60)

    assert handing_over.units == frozenset(UNITS)
    assert len(taking.units) == 3
    assert settled.units == frozenset(UNITS) - taking.units


class CountingConnection:
    """Wraps a store's PostgresConnection and records each statement."""

    def __init__(self, connection) -> None:
        self._connection = connection
        self.statements = []

    def execute_atomic(self, statement, parameters=()):
        self.statements.append(statement)
        return self._connection.execute_atomic(statement, parameters)

    def execute(self, statement, parameters=()):
        self.statements.append(statement)
        return self._connection.execute(statement, parameters)

    def __getattr__(self, name):
        return getattr(self._connection, name)


@pytest.mark.parametrize("unit_count", [1, 6, 40])
def test_a_settled_replica_renews_all_its_leases_in_one_statement(postgres_dsn, unit_count) -> None:
    units = ["agent:{:02d}".format(index) for index in range(unit_count)] + [FALLBACK_UNIT]
    leases = PostgresSchedulerLeases(postgres_dsn)
    leases.balance("replica-a", AT, units, 60)
    counting = CountingConnection(leases._connection)
    leases._connection = counting

    assignment = leases.balance("replica-a", AT + timedelta(seconds=15), units, 60)

    assert assignment.units == frozenset(units)
    touching_leases = [statement for statement in counting.statements if "scheduler_leader_lease" in statement]
    assert len(touching_leases) == 1
    assert "UPDATE scheduler_leader_lease" in touching_leases[0]
    # The heartbeat and the renewal; nothing per unit.
    assert len(counting.statements) == 2


def test_a_lease_from_the_single_leader_design_is_left_alone(postgres_dsn) -> None:
    leases = PostgresSchedulerLeases(postgres_dsn)
    leases._connection.execute_atomic(
        "INSERT INTO scheduler_leader_lease VALUES ('scheduler', 'old-pod', %s, %s)",
        (AT.isoformat(), (AT + timedelta(hours=1)).isoformat()),
    )

    assignment = leases.balance("replica-a", AT, UNITS, 60)

    # A replica of this version does not wait for the old leader's lease:
    # during a rolling upgrade both schedule, and the dispatch ledger's
    # claims keep each slot to one dispatch.
    assert assignment.units == frozenset(UNITS)
    assert assignment.coordinator
    owners = dict(leases._connection.execute_atomic(
        "SELECT lease_name, owner_id FROM scheduler_leader_lease"
    ).fetchall())
    assert owners["scheduler"] == "old-pod"
    assert owners[COORDINATOR_LEASE] == "replica-a"


# ── what a pass evaluates ────────────────────────────────────────────────────

def job(job_id, environment, cron="* * * * *", event_key=None):
    return ScheduledJob(
        tenant_id="xogta",
        child_airflow_ref="finance-child",
        environment_name=environment,
        job=JobDefinition(
            job_id=job_id,
            name=job_id,
            project_id="finance",
            job_type="batch",
            launch_spec=LaunchSpec(
                runtime_type=RuntimeType.PYTHON,
                target_environment_ref=environment,
                execution_mode=ExecutionMode.LOCAL_POD,
                image="registry.example/finance:1",
            ),
        ),
        time_trigger=TimeTrigger(time_zone="UTC", cron=cron) if cron else None,
        event_trigger=EventTrigger(event_key) if event_key else None,
    )


class Schedules:
    def __init__(self, items):
        self.items = list(items)

    def scheduled_jobs(self):
        return list(self.items)

    def get(self, project_id, job_id):
        for item in self.items:
            if (item.job.project_id, item.job.job_id) == (project_id, job_id):
                return item
        raise KeyError(job_id)


class Registry:
    def __init__(self, environments):
        self.environments = environments

    def serving_agents_by_environment(self):
        return self.environments


class RecordingDispatcher:
    def __init__(self):
        self.work = []
        self._lock = Lock()

    def dispatch(self, work, preferred_agent=None):
        with self._lock:
            self.work.append(work)
        return work


ENVIRONMENTS = {"env-{}".format(index): ["agent-{}".format(index)] for index in range(4)}


def test_two_replicas_dispatch_every_due_slot_exactly_once(postgres_dsn) -> None:
    jobs = [job("job-{:02d}".format(index), "env-{}".format(index % 4)) for index in range(20)]
    # One whose environment nobody knows: the fallback unit schedules it.
    jobs.append(job("job-orphan", "decommissioned"))
    dispatcher = RecordingDispatcher()
    groups = PostgresAgentGroupStore(postgres_dsn)

    def replica(name):
        ledger = PostgresDispatchLedger(postgres_dsn)
        loop = SchedulerLoop(
            MasterScheduler(CalendarRegistry(), dispatcher), Schedules(jobs), States(), ledger,
        )
        partitioner = SchedulerPartitioner(
            SchedulingUnitSource(groups, Registry(ENVIRONMENTS)),
            PostgresSchedulerLeases(postgres_dsn),
            name,
            lease_seconds=60,
            poll_seconds=20,
        )
        return loop, partitioner

    replicas = [replica("replica-a"), replica("replica-b")]
    passes = [AT + timedelta(minutes=minute, seconds=second) for minute in range(4) for second in (0, 20, 40)]
    held = {}

    def run(index, at):
        loop, partitioner = replicas[index]
        assignment = partitioner.assign(at)
        held[index] = assignment.held
        loop.run_once(at, assignment)

    with ThreadPoolExecutor(max_workers=2) as pool:
        for at in passes:
            list(pool.map(run, [0, 1], [at, at]))

    slots = Counter((work.job_id, work.trigger_context.scheduled_for) for work in dispatcher.work)
    expected = {
        (scheduled.job.job_id, AT + timedelta(minutes=minute))
        for scheduled in jobs for minute in range(4)
    }
    assert set(slots) == expected
    assert all(count == 1 for count in slots.values()), [key for key, count in slots.items() if count > 1]
    # And by the end the work is split: each replica holds some of it.
    assert held[0] and held[1] and not held[0] & held[1]
    for _, partitioner in replicas:
        partitioner.close()


class States:
    def current_state(self):
        from artio_orchestra_master.scheduler import SchedulerState

        return SchedulerState()


def assignment_for(held, environments=ENVIRONMENTS, visibility=timedelta(minutes=3)):
    return SchedulerAssignment(compute_units([], environments), frozenset(held), True, visibility)


def test_a_pass_evaluates_only_the_jobs_of_the_units_it_holds(postgres_dsn) -> None:
    dispatcher = RecordingDispatcher()
    jobs = [job("job-0", "env-0"), job("job-1", "env-1"), job("job-orphan", "gone")]
    loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher), Schedules(jobs), States(),
        PostgresDispatchLedger(postgres_dsn),
    )

    result = loop.run_once(AT, assignment_for({"agent:agent-1"}))

    assert result.evaluated == 1
    assert [work.launch_spec.target_environment_ref for work in dispatcher.work] == ["env-1"]
    assert loop.run_once(AT, assignment_for({FALLBACK_UNIT})).evaluated == 1
    assert [work.launch_spec.target_environment_ref for work in dispatcher.work] == ["env-1", "gone"]


def test_run_requests_are_partitioned_by_the_requested_jobs_unit(postgres_dsn) -> None:
    # Never due at AT, so only the run requests dispatch.
    jobs = [job("job-0", "env-0", cron="0 0 1 1 *"), job("job-1", "env-1", cron="0 0 1 1 *")]
    schedules = Schedules(jobs)
    requests = PostgresRunRequestStore(postgres_dsn)
    for request_id, job_id in (("r0", "job-0"), ("r1", "job-1"), ("r-unknown", "no-such-job")):
        requests.enqueue(RunRequest(request_id, "finance", job_id, "rajesh", AT))
    dispatcher = RecordingDispatcher()
    loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher), schedules, States(),
        PostgresDispatchLedger(postgres_dsn),
        manual_runs=ManualRunProcessor(schedules, requests, dispatcher),
    )

    loop.run_once(AT, assignment_for({"agent:agent-1"}))

    manual = [work for work in dispatcher.work if work.trigger_context.details.get("trigger_source") == "MANUAL"]
    assert [work.trigger_context.details["request_id"] for work in manual] == ["r1"]
    statuses = {item.request_id: item.status for item in requests.list_for_project("finance")}
    assert statuses == {"r0": "PENDING", "r1": "DISPATCHED", "r-unknown": "PENDING"}

    # The fallback unit's holder takes the request nobody's jobs cover.
    loop.run_once(AT, assignment_for({FALLBACK_UNIT}))
    statuses = {item.request_id: item.status for item in requests.list_for_project("finance")}
    assert statuses == {"r0": "PENDING", "r1": "DISPATCHED", "r-unknown": "REJECTED"}


def test_an_event_consumed_by_one_replica_still_fires_the_other_replicas_units(postgres_dsn) -> None:
    states = PostgresSchedulerStateStore(postgres_dsn)
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    jobs = [job("on-close-0", "env-0", cron=None, event_key="close"), job("on-close-1", "env-1", cron=None, event_key="close")]
    dispatcher = RecordingDispatcher()

    def loop():
        return SchedulerLoop(
            MasterScheduler(CalendarRegistry(), dispatcher), Schedules(jobs), states,
            PostgresDispatchLedger(postgres_dsn),
        )

    states.record_event("finance", "close", "occurrence-1", now)
    first, second = loop(), loop()
    first.run_once(now, assignment_for({"agent:agent-0"}))
    assert [work.job_id for work in dispatcher.work] == ["on-close-0"]
    assert states.current_state().project_events == frozenset()

    # The other replica's pass comes later; the occurrence is still live
    # for its unit, and once only.
    second.run_once(now + timedelta(seconds=20), assignment_for({"agent:agent-1"}))
    second.run_once(now + timedelta(minutes=1), assignment_for({"agent:agent-1"}))
    first.run_once(now + timedelta(minutes=1), assignment_for({"agent:agent-0"}))
    assert sorted(work.job_id for work in dispatcher.work) == ["on-close-0", "on-close-1"]


def test_one_replica_consumes_an_event_for_every_unit_it_holds(postgres_dsn) -> None:
    states = PostgresSchedulerStateStore(postgres_dsn)
    now = datetime.now(timezone.utc).replace(second=0, microsecond=0)
    jobs = [job("on-close-0", "env-0", cron=None, event_key="close"), job("on-close-1", "env-1", cron=None, event_key="other")]
    dispatcher = RecordingDispatcher()
    loop = SchedulerLoop(
        MasterScheduler(CalendarRegistry(), dispatcher), Schedules(jobs), states,
        PostgresDispatchLedger(postgres_dsn),
    )
    every_unit = compute_units([], ENVIRONMENTS).ids

    states.record_event("finance", "close", "occurrence-1", now)
    loop.run_once(now, assignment_for(every_unit))

    # As a single scheduler: consumed, and live for no unit afterwards.
    assert states.unit_events(list(every_unit), now - timedelta(minutes=3)) == {}
    assert states.unit_events(["agent:agent-9"], now - timedelta(minutes=3)) == {
        "agent:agent-9": frozenset({("finance", "close")})
    }
    # Past the visibility window an occurrence another unit consumed is gone.
    assert states.unit_events(["agent:agent-9"], now + timedelta(minutes=1)) == {}


def test_an_event_consumed_before_units_existed_stays_consumed(postgres_dsn) -> None:
    states = PostgresSchedulerStateStore(postgres_dsn)
    now = datetime.now(timezone.utc)
    states.record_event("finance", "close", "occurrence-1", now)
    states.consume_event("finance", "close")

    assert states.unit_events(["agent:agent-0"], now - timedelta(minutes=3)) == {}
