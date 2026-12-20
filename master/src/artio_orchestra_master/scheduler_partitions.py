"""Scheduling partitioned by Agent, so several scheduler replicas share the work.

A scheduling unit is a set of Agents whose jobs one scheduler replica
evaluates. By default every Agent is its own unit. An administrator may group
small Agents into one named unit, and Agents that serve the same target
environment are always put in one unit: a job may run on any of its
environment's serving agents, so splitting them would set two schedulers on
the same jobs. A job belongs to the unit of its environment's serving agents;
a job whose environment is unknown or has no serving agent belongs to the
fallback unit, so nothing is left unscheduled.

Each replica holds a lease per unit it evaluates, all renewed in one
statement per pass, and takes or gives up units to hold its fair share of
them. The dispatch ledger's per-slot claim remains what makes a slot fire
once: leases decide who does the work, and a moment of overlap while a unit
changes hands costs a wasted claim, never a second dispatch.
"""

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from hashlib import sha256
from threading import RLock
from typing import Dict, FrozenSet, Iterable, List, Mapping, Sequence, Tuple

import psycopg

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.postgres_migrations import migrate_postgres_component


FALLBACK_UNIT = "fallback"
# The lease whose holder runs what must happen once across all replicas.
COORDINATOR_LEASE = "scheduler:coordinator"
_UNIT_LEASE_PREFIX = "scheduler:unit:"


@dataclass(frozen=True)
class AgentGroup:
    """Agents an administrator has put in one scheduling unit."""

    group_id: str
    project_id: str
    agents: Tuple[str, ...]
    version: int = 1

    def __post_init__(self) -> None:
        for name in ("group_id", "project_id"):
            if not getattr(self, name).strip():
                raise ValueError("{} is required".format(name))
        if not self.agents or any(not agent.strip() for agent in self.agents):
            raise ValueError("an agent group needs at least one agent")
        if len(set(self.agents)) != len(self.agents):
            raise ValueError("an agent group lists each agent once")
        if self.version < 1:
            raise ValueError("version must be at least one")


class PostgresAgentGroupStore:
    """Named Agent groups, kept like environments: each belongs to a project,
    and its ID is unique across the Orchestra. An Agent is in at most one
    group across all projects, because units are global: two groups sharing
    an Agent would be one unit under two names."""

    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "agent-groups")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def create(self, group: AgentGroup) -> AgentGroup:
        with self._lock:
            try:
                with self._connection:
                    self._connection.execute(
                        "INSERT INTO agent_groups (group_id, project_id, version) VALUES (%s, %s, 1)",
                        (group.group_id, group.project_id),
                    )
                    self._insert_members(group)
            except psycopg.errors.UniqueViolation as error:
                if error.diag.constraint_name == "agent_groups_pkey":
                    raise ValueError("agent group {} already exists".format(group.group_id)) from error
                raise _already_grouped() from error
        return self.get(group.project_id, group.group_id)

    def update(self, group: AgentGroup, expected_version: int) -> AgentGroup:
        with self._lock:
            try:
                with self._connection:
                    cursor = self._connection.execute(
                        """
                        UPDATE agent_groups SET version = version + 1
                        WHERE group_id = %s AND project_id = %s AND version = %s
                        """,
                        (group.group_id, group.project_id, expected_version),
                    )
                    if cursor.rowcount != 1:
                        self.get(group.project_id, group.group_id)
                        raise ValueError("agent group version conflict")
                    self._connection.execute(
                        "DELETE FROM agent_group_members WHERE group_id = %s",
                        (group.group_id,),
                    )
                    self._insert_members(group)
            except psycopg.errors.UniqueViolation as error:
                raise _already_grouped() from error
        return self.get(group.project_id, group.group_id)

    def delete(self, project_id: str, group_id: str, expected_version: int) -> None:
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                DELETE FROM agent_groups
                WHERE group_id = %s AND project_id = %s AND version = %s
                """,
                (group_id, project_id, expected_version),
            )
            if cursor.rowcount != 1:
                self.get(project_id, group_id)
                raise ValueError("agent group version conflict")

    def get(self, project_id: str, group_id: str) -> AgentGroup:
        groups = self._select("WHERE g.group_id = %s AND g.project_id = %s", (group_id, project_id))
        if not groups:
            raise KeyError("unknown agent group: {}".format(group_id))
        return groups[0]

    def list_for_project(self, project_id: str) -> List[AgentGroup]:
        return self._select("WHERE g.project_id = %s", (project_id,))

    def list_all(self) -> List[AgentGroup]:
        return self._select("", ())

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def _select(self, where: str, parameters: Sequence[str]) -> List[AgentGroup]:
        with self._lock:
            # nosemgrep: python.sqlalchemy.security.sqlalchemy-execute-raw-query.sqlalchemy-execute-raw-query -- FP: the WHERE fragment is a constant chosen inside this module; values are bound parameters
            rows = self._connection.execute(
                """
                SELECT g.group_id, g.project_id, g.version, m.agent_id
                FROM agent_groups g JOIN agent_group_members m ON m.group_id = g.group_id
                {}
                ORDER BY g.group_id, m.position
                """.format(where),  # nosec B608 -- FP: the WHERE fragment is a constant chosen inside this module; values are bound parameters
                parameters,
            ).fetchall()
        groups: Dict[str, Tuple[str, int, List[str]]] = {}
        for row in rows:
            groups.setdefault(row[0], (row[1], row[2], []))[2].append(row[3])
        return [
            AgentGroup(group_id, project_id, tuple(agents), version)
            for group_id, (project_id, version, agents) in groups.items()
        ]

    def _insert_members(self, group: AgentGroup) -> None:
        # Checked first for a message that names the Agent; the members'
        # primary key is what holds when two administrators race.
        taken = self._connection.execute(
            """
            SELECT agent_id FROM agent_group_members
            WHERE agent_id = ANY(%s) AND group_id <> %s ORDER BY agent_id
            """,
            (list(group.agents), group.group_id),
        ).fetchall()
        if taken:
            # The other group may belong to another project, so it is not named.
            raise ValueError("agent {} already belongs to an agent group".format(taken[0][0]))
        self._connection.executemany(
            "INSERT INTO agent_group_members (agent_id, group_id, position) VALUES (%s, %s, %s)",
            ((agent, group.group_id, position) for position, agent in enumerate(group.agents)),
        )


def _already_grouped() -> ValueError:
    return ValueError("an agent in this group already belongs to another agent group")


@dataclass(frozen=True)
class SchedulingUnits:
    """Which unit each environment's jobs belong to, and every unit there is.

    Unit IDs are deterministic, so every replica computing them from the
    same groups and environments names the same units: ``group:<id>`` for a
    unit containing an explicit group (the smallest group ID when an
    environment's failover agents join two groups), ``agent:<id>`` for a
    lone Agent, ``agents:<id>,<id>,...`` (sorted) for Agents joined only by
    serving one environment, and ``fallback``. An ID derived from members
    changes when its members do; the jobs move with it, and the old unit's
    lease simply expires.
    """

    environment_units: Mapping[str, str]

    @property
    def ids(self) -> Tuple[str, ...]:
        """Every unit that has jobs to schedule, plus the fallback unit."""
        return tuple(sorted(set(self.environment_units.values()) | {FALLBACK_UNIT}))

    def unit_of(self, environment_ref: str) -> str:
        return self.environment_units.get(environment_ref, FALLBACK_UNIT)


def compute_units(
    groups: Iterable[AgentGroup],
    serving_agents: Mapping[str, Sequence[str]],
) -> SchedulingUnits:
    """Units are the connected components of Agents linked by an explicit
    group or by serving the same environment.

    Only units with an environment are listed (see SchedulingUnits.ids):
    one without has no jobs, and would only take a lease and skew the share
    each replica holds.
    """
    parent: Dict[str, str] = {}

    def find(agent: str) -> str:
        parent.setdefault(agent, agent)
        while parent[agent] != agent:
            parent[agent] = parent[parent[agent]]
            agent = parent[agent]
        return agent

    def union(agents: Sequence[str]) -> None:
        roots = [find(agent) for agent in agents]
        for root in roots[1:]:
            parent[root] = roots[0]

    group_of: Dict[str, str] = {}
    for group in groups:
        for agent in group.agents:
            if agent in group_of and group_of[agent] != group.group_id:
                raise ValueError(
                    "agent {} is in two agent groups: {} and {}".format(
                        agent, group_of[agent], group.group_id
                    )
                )
            group_of[agent] = group.group_id
        union(group.agents)
    for agents in serving_agents.values():
        if agents:
            union(list(agents))

    components: Dict[str, set] = {}
    for agent in list(parent):
        components.setdefault(find(agent), set()).add(agent)
    unit_of_agent: Dict[str, str] = {}
    for agents in components.values():
        named = sorted({group_of[agent] for agent in agents if agent in group_of})
        if named:
            unit = "group:" + named[0]
        elif len(agents) == 1:
            unit = "agent:" + next(iter(agents))
        else:
            unit = "agents:" + ",".join(sorted(agents))
        for agent in agents:
            unit_of_agent[agent] = unit
    return SchedulingUnits({
        environment_id: unit_of_agent[agents[0]]
        for environment_id, agents in serving_agents.items()
        if agents
    })


class SchedulingUnitSource:
    """Computes the current units from the stored groups and environments."""

    def __init__(self, groups, registry) -> None:
        self._groups = groups
        self._registry = registry

    def current(self) -> SchedulingUnits:
        return compute_units(self._groups.list_all(), self._registry.serving_agents_by_environment())


@dataclass(frozen=True)
class LeaseAssignment:
    # The units this replica evaluates this pass: those it holds, and those
    # it has just given up (see balance).
    units: FrozenSet[str]
    coordinator: bool


def _affinity(replica_id: str, unit: str) -> str:
    # Rendezvous ordering: each replica prefers a different order of units,
    # so replicas starting together mostly reach for different free units,
    # and a replica giving units up gives up the ones it cares least about.
    return sha256("{}\0{}".format(replica_id, unit).encode()).hexdigest()


class PostgresSchedulerLeases:
    """Leases on scheduling units, and the fair share each replica holds.

    Unit leases are rows of scheduler_leader_lease named
    ``scheduler:unit:<unit id>``; the coordinator lease is
    ``scheduler:coordinator``. A replica also keeps a heartbeat row in
    scheduler_replicas, so each knows how many are alive.

    The share is exact, not a ceiling every replica may fill: with U units
    and R live replicas, sorted by ID, the first U mod R replicas hold
    floor(U/R) + 1 and the rest floor(U/R). The quotas add up to U, so a
    split is fair (no two replicas differ by more than one), and they depend
    only on the live set, so replicas do not trade units back and forth: a
    replica gives units up only when it holds more than its quota, which
    happens when a replica joins or the units change. A dead replica's
    heartbeat and leases expire together, after which the others' quotas
    grow and they take its units.
    """

    def __init__(self, dsn: str) -> None:
        migrate_postgres_component(dsn, "scheduler-leader")
        self._connection = PostgresConnection(dsn)
        self._lock = RLock()

    def balance(
        self,
        replica_id: str,
        at: datetime,
        units: Sequence[str],
        lease_seconds: int = 60,
    ) -> LeaseAssignment:
        """Renew this replica's leases and move it towards its share.

        Two statements when the split is settled, the heartbeat and the
        renewal of every lease held; one more to take units, one more to
        give them up.
        """
        if not replica_id.strip():
            raise ValueError("scheduler replica_id is required")
        if at.tzinfo is None:
            raise ValueError("scheduler lease timestamp must be timezone-aware")
        if lease_seconds < 1:
            raise ValueError("scheduler lease seconds must be positive")
        now = at.astimezone(timezone.utc)
        expires = (now + timedelta(seconds=lease_seconds)).isoformat()
        wanted = {_UNIT_LEASE_PREFIX + unit: unit for unit in units}
        with self._lock:
            live = self._heartbeat(replica_id, now, expires)
            held, taken = self._renew(replica_id, now, expires)
            held_units = {wanted[name] for name in held if name in wanted}
            coordinator = COORDINATOR_LEASE in held
            rank = sorted(live).index(replica_id)
            quota = len(wanted) // len(live) + (1 if rank < len(wanted) % len(live) else 0)
            ours = sorted(held_units, key=lambda unit: _affinity(replica_id, unit))
            stale = [name for name in held if name != COORDINATOR_LEASE and name not in wanted]
            surplus = ours[:max(0, len(ours) - quota)]
            if stale or surplus:
                self._release(replica_id, stale + [_UNIT_LEASE_PREFIX + unit for unit in surplus])
                # Given up, and still evaluated this pass: the replica taking
                # a unit over does so on its next pass, so evaluating it here
                # once more leaves no pass in which nobody does.
                handed_over = set(surplus)
                held_units -= handed_over
            else:
                handed_over = set()
            free = sorted(
                (unit for name, unit in wanted.items() if name not in held and name not in taken),
                key=lambda unit: _affinity(replica_id, unit),
                reverse=True,
            )
            candidates = [_UNIT_LEASE_PREFIX + unit for unit in free[:max(0, quota - len(held_units))]]
            if not coordinator and COORDINATOR_LEASE not in taken:
                candidates.append(COORDINATOR_LEASE)
            if candidates:
                acquired = self._acquire(replica_id, now, expires, candidates)
                held_units |= {wanted[name] for name in acquired if name in wanted}
                coordinator = coordinator or COORDINATOR_LEASE in acquired
        return LeaseAssignment(frozenset(held_units | handed_over), coordinator)

    def release(self, replica_id: str) -> None:
        """Give up every lease and the heartbeat, so the other replicas
        take this one's units on their next pass instead of after expiry."""
        with self._lock, self._connection:
            self._connection.execute(
                "DELETE FROM scheduler_leader_lease WHERE owner_id = %s AND lease_name LIKE 'scheduler:%%'",
                (replica_id,),
            )
            self._connection.execute(
                "DELETE FROM scheduler_replicas WHERE replica_id = %s",
                (replica_id,),
            )

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def _heartbeat(self, replica_id: str, now: datetime, expires: str) -> List[str]:
        # The live replicas are read in the statement that writes this
        # replica's heartbeat; the read cannot see that write, so this
        # replica is added to what it returns. Replicas gone for a day are
        # deleted here, so restarted pods with new names do not accumulate.
        rows = self._connection.execute_atomic(
            """
            WITH beat AS (
                INSERT INTO scheduler_replicas (replica_id, expires_at) VALUES (%s, %s)
                ON CONFLICT (replica_id) DO UPDATE SET expires_at = excluded.expires_at
            ), gone AS (
                DELETE FROM scheduler_replicas
                WHERE expires_at::timestamptz < %s::timestamptz AND replica_id <> %s
            )
            SELECT replica_id FROM scheduler_replicas
            WHERE expires_at::timestamptz > %s::timestamptz AND replica_id <> %s
            """,
            (
                replica_id,
                expires,
                (now - timedelta(days=1)).isoformat(),
                replica_id,
                now.isoformat(),
                replica_id,
            ),
        ).fetchall()
        return [row[0] for row in rows] + [replica_id]

    def _renew(self, replica_id: str, now: datetime, expires: str) -> Tuple[set, set]:
        """Renew every lease this replica holds, in one statement, and read
        which leases other replicas hold live.

        A lease of ours that expired is renewed too: nobody has taken it, or
        its row would no longer name us, and the row lock orders this update
        against a takeover of the same row.

        The rows are locked in lease_name order, as _acquire and _release
        lock theirs; see _acquire for why every statement here must.
        """
        rows = self._connection.execute_atomic(
            """
            WITH renewed AS (
                UPDATE scheduler_leader_lease SET expires_at = %s
                WHERE lease_name IN (
                    SELECT lease_name FROM scheduler_leader_lease
                    WHERE owner_id = %s AND lease_name LIKE 'scheduler:%%'
                    ORDER BY lease_name
                    FOR UPDATE
                )
                RETURNING lease_name
            )
            SELECT lease_name, TRUE FROM renewed
            UNION ALL
            SELECT lease_name, FALSE FROM scheduler_leader_lease
            WHERE owner_id <> %s AND lease_name LIKE 'scheduler:%%'
              AND expires_at::timestamptz > %s::timestamptz
            """,
            (expires, replica_id, replica_id, now.isoformat()),
        ).fetchall()
        return {row[0] for row in rows if row[1]}, {row[0] for row in rows if not row[1]}

    def _release(self, replica_id: str, names: List[str]) -> None:
        # Locked in lease_name order before the delete, as in _acquire.
        self._connection.execute_atomic(
            """
            DELETE FROM scheduler_leader_lease WHERE lease_name IN (
                SELECT lease_name FROM scheduler_leader_lease
                WHERE owner_id = %s AND lease_name = ANY(%s)
                ORDER BY lease_name
                FOR UPDATE
            )
            """,
            (replica_id, names),
        )

    def _acquire(self, replica_id: str, now: datetime, expires: str, names: List[str]) -> set:
        # A lease is taken only when it is absent or expired; two replicas
        # reaching for the same one serialize on its row and one of them
        # gets it. The loser holds fewer for a pass and tops up on the next.
        #
        # The names go in sorted, never in the caller's order. balance()
        # lists them by this replica's affinity, which is a different order
        # on every replica, and one statement takes its rows' locks one
        # after another: replica A inserting unit X then Y while replica B
        # inserts Y then X each waits on the other's uncommitted row, and
        # PostgreSQL aborts one with a deadlock (40P01; CI saw it in
        # test_two_replicas_dispatch_every_due_slot_exactly_once, "while
        # inserting index tuple ... scheduler_leader_lease"). In one global
        # order whoever loses a row waits for the holder, who never waits
        # back. unnest yields the array in order and the INSERT takes rows
        # in the order the SELECT gives them; ORDER BY says so explicitly.
        rows = self._connection.execute_atomic(
            """
            INSERT INTO scheduler_leader_lease (lease_name, owner_id, acquired_at, expires_at)
            SELECT name, %s, %s, %s FROM unnest(%s::text[]) AS c(name)
            ORDER BY name
            ON CONFLICT (lease_name) DO UPDATE SET
                owner_id = excluded.owner_id,
                acquired_at = excluded.acquired_at,
                expires_at = excluded.expires_at
            WHERE scheduler_leader_lease.expires_at::timestamptz <= %s::timestamptz
            RETURNING lease_name
            """,
            (replica_id, now.isoformat(), expires, sorted(names), now.isoformat()),
        ).fetchall()
        return {row[0] for row in rows}


@dataclass(frozen=True)
class SchedulerAssignment:
    """What one scheduler pass may evaluate: the units this replica holds,
    and whether it also holds the coordinator lease."""

    units: SchedulingUnits
    held: FrozenSet[str]
    coordinator: bool
    # How long after one unit consumes an event occurrence another unit may
    # still fire on it; see PostgresSchedulerStateStore.unit_events.
    event_visibility: timedelta

    def holds(self, scheduled) -> bool:
        return self.units.unit_of(scheduled.job.launch_spec.target_environment_ref) in self.held

    def unit_of(self, scheduled) -> str:
        return self.units.unit_of(scheduled.job.launch_spec.target_environment_ref)


class SchedulerPartitioner:
    """One replica's view of the partition: computes the units, balances
    its leases, and says what this pass may evaluate."""

    def __init__(
        self,
        unit_source,
        leases,
        replica_id: str,
        lease_seconds: int = 60,
        poll_seconds: float = 15.0,
    ) -> None:
        self._unit_source = unit_source
        self._leases = leases
        self._replica_id = replica_id
        self._lease_seconds = lease_seconds
        # A unit is evaluated within a poll interval of another unit
        # consuming an event, or, if its replica died, within a lease of
        # being taken over plus a poll; twice the lease plus a poll covers
        # both.
        self._event_visibility = timedelta(seconds=2 * lease_seconds + poll_seconds)

    def assign(self, at: datetime) -> SchedulerAssignment:
        units = self._unit_source.current()
        leased = self._leases.balance(self._replica_id, at, units.ids, self._lease_seconds)
        return SchedulerAssignment(units, leased.units, leased.coordinator, self._event_visibility)

    def close(self) -> None:
        try:
            self._leases.release(self._replica_id)
        finally:
            self._leases.close()

