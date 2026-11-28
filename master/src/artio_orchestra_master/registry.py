import json
import sqlite3
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from threading import RLock
from typing import Dict, List, Mapping, Optional, Set, Tuple, Union

from artio_orchestra_core import ExecutionMode, LaunchSpec, LockMode, RuntimeResources, RuntimeType
from artio_orchestra_master.database import SQLiteMigration, configure_sqlite, migrate_sqlite, require_columns
from artio_orchestra_master.recovery_policy import RecoveryPolicy


class EnvironmentKind(str, Enum):
    K8S_CLUSTER = "K8S_CLUSTER"
    CLOUD_PROJECT = "CLOUD_PROJECT"


@dataclass(frozen=True)
class TargetEnvironment:
    environment_id: str
    name: str
    kind: EnvironmentKind
    project_id: str
    region: str
    runtime_identity_ref: str
    serving_agents: Tuple[str, ...]
    endpoints: Mapping[str, str] = field(default_factory=dict)
    version: int = 1

    def __post_init__(self) -> None:
        for name in (
            "environment_id",
            "name",
            "project_id",
            "region",
            "runtime_identity_ref",
        ):
            if not getattr(self, name).strip():
                raise ValueError("{} is required".format(name))
        if not self.serving_agents or any(not agent.strip() for agent in self.serving_agents):
            raise ValueError("at least one serving agent is required")
        if self.version < 1:
            raise ValueError("version must be at least one")


@dataclass(frozen=True)
class JobDefinition:
    job_id: str
    name: str
    project_id: str
    job_type: str
    launch_spec: LaunchSpec
    dependencies: Tuple[str, ...] = ()
    priority: int = 0
    timeout_seconds: Optional[int] = None
    retries: int = 0
    recovery_policy: RecoveryPolicy = field(default_factory=RecoveryPolicy)
    extra_attributes: bytes = b""
    enabled: bool = True
    version: int = 1

    def __post_init__(self) -> None:
        for name in ("job_id", "name", "project_id", "job_type"):
            if not getattr(self, name).strip():
                raise ValueError("{} is required".format(name))
        if self.job_id in self.dependencies:
            raise ValueError("job cannot depend on itself")
        if len(set(self.dependencies)) != len(self.dependencies):
            raise ValueError("job dependencies must be unique")
        if self.retries < 0:
            raise ValueError("retries cannot be negative")
        if self.timeout_seconds is not None and self.timeout_seconds < 1:
            raise ValueError("timeout_seconds must be positive")
        if not isinstance(self.extra_attributes, bytes):
            raise TypeError("extra_attributes must remain opaque bytes")
        if self.version < 1:
            raise ValueError("version must be at least one")


class EnvironmentRegistry:
    def __init__(self, database: Union[str, Path] = ":memory:") -> None:
        self._connection = sqlite3.connect(str(database), check_same_thread=False)
        self._connection.row_factory = sqlite3.Row
        configure_sqlite(self._connection, foreign_keys=True)
        self._lock = RLock()
        with self._connection:
            self._connection.executescript(
                """
                CREATE TABLE IF NOT EXISTS target_environments (
                    environment_id TEXT PRIMARY KEY,
                    name TEXT NOT NULL,
                    kind TEXT NOT NULL,
                    project_id TEXT NOT NULL,
                    region TEXT NOT NULL,
                    runtime_identity_ref TEXT NOT NULL,
                    endpoints_json TEXT NOT NULL,
                    version INTEGER NOT NULL CHECK (version >= 1)
                );
                CREATE TABLE IF NOT EXISTS environment_agents (
                    environment_id TEXT NOT NULL REFERENCES target_environments(environment_id)
                        ON DELETE CASCADE,
                    agent_id TEXT NOT NULL,
                    position INTEGER NOT NULL,
                    PRIMARY KEY (environment_id, agent_id),
                    UNIQUE (environment_id, position)
                );
                CREATE TABLE IF NOT EXISTS delegation_grants (
                    environment_id TEXT NOT NULL REFERENCES target_environments(environment_id)
                        ON DELETE CASCADE,
                    project_id TEXT NOT NULL,
                    identity_ref TEXT NOT NULL,
                    PRIMARY KEY (environment_id, identity_ref)
                );
                CREATE TABLE IF NOT EXISTS job_definitions (
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    name TEXT NOT NULL,
                    job_type TEXT NOT NULL,
                    target_environment_ref TEXT NOT NULL
                        REFERENCES target_environments(environment_id),
                    launch_spec_json TEXT NOT NULL,
                    priority INTEGER NOT NULL,
                    timeout_seconds INTEGER,
                    retries INTEGER NOT NULL,
                    recovery_policy BLOB NOT NULL DEFAULT X'',
                    extra_attributes BLOB NOT NULL,
                    enabled INTEGER NOT NULL,
                    version INTEGER NOT NULL CHECK (version >= 1),
                    PRIMARY KEY (project_id, job_id)
                );
                CREATE TABLE IF NOT EXISTS job_dependencies (
                    project_id TEXT NOT NULL,
                    job_id TEXT NOT NULL,
                    depends_on_job_id TEXT NOT NULL,
                    position INTEGER NOT NULL,
                    PRIMARY KEY (project_id, job_id, depends_on_job_id),
                    UNIQUE (project_id, job_id, position),
                    FOREIGN KEY (project_id, job_id)
                        REFERENCES job_definitions(project_id, job_id) ON DELETE CASCADE,
                    FOREIGN KEY (project_id, depends_on_job_id)
                        REFERENCES job_definitions(project_id, job_id)
                );
                """
            )
        migrate_sqlite(
            self._connection,
            "registry",
            (
                SQLiteMigration(1, require_columns({
                    "target_environments": ("environment_id", "project_id", "version"),
                    "environment_agents": ("environment_id", "agent_id", "position"),
                    "delegation_grants": ("environment_id", "project_id", "identity_ref"),
                    "job_definitions": ("project_id", "job_id", "launch_spec_json", "version"),
                    "job_dependencies": ("project_id", "job_id", "depends_on_job_id"),
                })),
                SQLiteMigration(2, self._add_recovery_policy_column),
            ),
        )
        with self._connection:
            self._connection.executescript(
                """
                CREATE INDEX IF NOT EXISTS idx_target_environments_project
                    ON target_environments(project_id);
                CREATE INDEX IF NOT EXISTS idx_job_definitions_environment
                    ON job_definitions(target_environment_ref);
                """
            )

    def register(self, environment: TargetEnvironment) -> None:
        with self._lock:
            try:
                with self._connection:
                    self._insert(environment)
            except sqlite3.IntegrityError as error:
                if self.get(environment.environment_id) == environment:
                    return
                raise ValueError(
                    "environment {} already exists".format(environment.environment_id)
                ) from error

    def update(self, environment: TargetEnvironment, expected_version: int) -> TargetEnvironment:
        with self._lock, self._connection:
            current = self.get(environment.environment_id)
            if current.version != expected_version:
                raise ValueError("environment version conflict")
            if current.project_id != environment.project_id:
                referenced = self._connection.execute(
                    """
                    SELECT 1 FROM job_definitions
                    WHERE target_environment_ref = ? LIMIT 1
                    """,
                    (environment.environment_id,),
                ).fetchone()
                if referenced is not None:
                    raise ValueError("cannot move an environment referenced by jobs")
            cursor = self._connection.execute(
                """
                UPDATE target_environments
                SET name = ?, kind = ?, project_id = ?, region = ?,
                    runtime_identity_ref = ?, endpoints_json = ?, version = version + 1
                WHERE environment_id = ? AND version = ?
                """,
                (
                    environment.name,
                    environment.kind.value,
                    environment.project_id,
                    environment.region,
                    environment.runtime_identity_ref,
                    json.dumps(dict(environment.endpoints), sort_keys=True),
                    environment.environment_id,
                    expected_version,
                ),
            )
            if cursor.rowcount != 1:
                if self._exists(environment.environment_id):
                    raise ValueError("environment version conflict")
                raise KeyError("unknown target environment: {}".format(environment.environment_id))
            self._connection.execute(
                "DELETE FROM environment_agents WHERE environment_id = ?",
                (environment.environment_id,),
            )
            self._insert_agents(environment.environment_id, environment.serving_agents)
        return self.get(environment.environment_id)

    def get(self, environment_id: str) -> TargetEnvironment:
        with self._lock:
            row = self._connection.execute(
                "SELECT * FROM target_environments WHERE environment_id = ?",
                (environment_id,),
            ).fetchone()
            if row is None:
                raise KeyError("unknown target environment: {}".format(environment_id))
            agents = self._connection.execute(
                """
                SELECT agent_id FROM environment_agents
                WHERE environment_id = ? ORDER BY position
                """,
                (environment_id,),
            ).fetchall()
        return TargetEnvironment(
            environment_id=row["environment_id"],
            name=row["name"],
            kind=EnvironmentKind(row["kind"]),
            project_id=row["project_id"],
            region=row["region"],
            runtime_identity_ref=row["runtime_identity_ref"],
            serving_agents=tuple(agent["agent_id"] for agent in agents),
            endpoints=json.loads(row["endpoints_json"]),
            version=row["version"],
        )

    def list_for_project(self, project_id: str) -> List[TargetEnvironment]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT environment_id FROM target_environments
                WHERE project_id = ? ORDER BY environment_id
                """,
                (project_id,),
            ).fetchall()
        return [self.get(row["environment_id"]) for row in rows]

    def grant_identity(self, environment_id: str, project_id: str, identity_ref: str) -> None:
        if not identity_ref.strip():
            raise ValueError("identity_ref is required")
        environment = self.get(environment_id)
        if environment.project_id != project_id:
            raise ValueError("target environment does not belong to project {}".format(project_id))
        with self._lock, self._connection:
            self._connection.execute(
                """
                INSERT OR IGNORE INTO delegation_grants (
                    environment_id, project_id, identity_ref
                ) VALUES (?, ?, ?)
                """,
                (environment_id, project_id, identity_ref),
            )

    def revoke_identity(self, environment_id: str, identity_ref: str) -> None:
        environment = self.get(environment_id)
        if identity_ref == environment.runtime_identity_ref:
            raise ValueError("cannot revoke the target environment default identity")
        with self._lock, self._connection:
            self._connection.execute(
                """
                DELETE FROM delegation_grants
                WHERE environment_id = ? AND identity_ref = ?
                """,
                (environment_id, identity_ref),
            )

    def is_identity_granted(
        self, environment_id: str, project_id: str, identity_ref: str
    ) -> bool:
        environment = self.get(environment_id)
        if environment.project_id != project_id:
            return False
        if environment.runtime_identity_ref == identity_ref:
            return True
        with self._lock:
            return (
                self._connection.execute(
                    """
                    SELECT 1 FROM delegation_grants
                    WHERE environment_id = ? AND project_id = ? AND identity_ref = ?
                    """,
                    (environment_id, project_id, identity_ref),
                ).fetchone()
                is not None
            )

    def register_job(self, job: JobDefinition) -> None:
        self._validate_job_references(job)
        with self._lock:
            try:
                with self._connection:
                    self._insert_job(job)
                    self._insert_dependencies(job)
                    self._assert_acyclic(job.project_id)
            except sqlite3.IntegrityError as error:
                try:
                    existing = self.get_job(job.project_id, job.job_id)
                except KeyError:
                    raise ValueError("job references an unknown dependency") from error
                if existing == job:
                    return
                raise ValueError("job {} already exists".format(job.job_id)) from error

    def update_job(self, job: JobDefinition, expected_version: int) -> JobDefinition:
        self._validate_job_references(job)
        with self._lock, self._connection:
            cursor = self._connection.execute(
                """
                UPDATE job_definitions
                SET name = ?, job_type = ?, target_environment_ref = ?,
                    launch_spec_json = ?, priority = ?, timeout_seconds = ?, retries = ?,
                    recovery_policy = ?, extra_attributes = ?, enabled = ?, version = version + 1
                WHERE project_id = ? AND job_id = ? AND version = ?
                """,
                (
                    job.name,
                    job.job_type,
                    job.launch_spec.target_environment_ref,
                    self._launch_to_json(job.launch_spec),
                    job.priority,
                    job.timeout_seconds,
                    job.retries,
                    job.recovery_policy.to_bytes(),
                    job.extra_attributes,
                    int(job.enabled),
                    job.project_id,
                    job.job_id,
                    expected_version,
                ),
            )
            if cursor.rowcount != 1:
                if self._job_exists(job.project_id, job.job_id):
                    raise ValueError("job version conflict")
                raise KeyError("unknown job: {}/{}".format(job.project_id, job.job_id))
            self._connection.execute(
                "DELETE FROM job_dependencies WHERE project_id = ? AND job_id = ?",
                (job.project_id, job.job_id),
            )
            self._insert_dependencies(job)
            self._assert_acyclic(job.project_id)
        return self.get_job(job.project_id, job.job_id)

    def get_job(self, project_id: str, job_id: str) -> JobDefinition:
        with self._lock:
            row = self._connection.execute(
                """
                SELECT * FROM job_definitions WHERE project_id = ? AND job_id = ?
                """,
                (project_id, job_id),
            ).fetchone()
            if row is None:
                raise KeyError("unknown job: {}/{}".format(project_id, job_id))
            dependencies = self._connection.execute(
                """
                SELECT depends_on_job_id FROM job_dependencies
                WHERE project_id = ? AND job_id = ? ORDER BY position
                """,
                (project_id, job_id),
            ).fetchall()
        return JobDefinition(
            job_id=row["job_id"],
            name=row["name"],
            project_id=row["project_id"],
            job_type=row["job_type"],
            launch_spec=self._launch_from_json(row["launch_spec_json"]),
            dependencies=tuple(item["depends_on_job_id"] for item in dependencies),
            priority=row["priority"],
            timeout_seconds=row["timeout_seconds"],
            retries=row["retries"],
            recovery_policy=RecoveryPolicy.from_bytes(bytes(row["recovery_policy"])),
            extra_attributes=bytes(row["extra_attributes"]),
            enabled=bool(row["enabled"]),
            version=row["version"],
        )

    def list_jobs(self, project_id: str) -> List[JobDefinition]:
        with self._lock:
            rows = self._connection.execute(
                """
                SELECT job_id FROM job_definitions
                WHERE project_id = ? ORDER BY job_id
                """,
                (project_id,),
            ).fetchall()
        return [self.get_job(project_id, row["job_id"]) for row in rows]

    def resolve_for_agent(
        self, environment_id: str, project_id: str, preferred_agent: Optional[str] = None
    ) -> Tuple[TargetEnvironment, str]:
        environment = self.get(environment_id)
        if environment.project_id != project_id:
            raise ValueError("target environment does not belong to project {}".format(project_id))
        if preferred_agent is not None:
            if preferred_agent not in environment.serving_agents:
                raise ValueError("agent {} cannot serve {}".format(preferred_agent, environment_id))
            return environment, preferred_agent
        return environment, environment.serving_agents[0]

    def close(self) -> None:
        with self._lock:
            self._connection.close()

    def _insert(self, environment: TargetEnvironment) -> None:
        self._connection.execute(
            """
            INSERT INTO target_environments (
                environment_id, name, kind, project_id, region,
                runtime_identity_ref, endpoints_json, version
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                environment.environment_id,
                environment.name,
                environment.kind.value,
                environment.project_id,
                environment.region,
                environment.runtime_identity_ref,
                json.dumps(dict(environment.endpoints), sort_keys=True),
                environment.version,
            ),
        )
        self._insert_agents(environment.environment_id, environment.serving_agents)

    def _insert_agents(self, environment_id: str, agents: Tuple[str, ...]) -> None:
        self._connection.executemany(
            """
            INSERT INTO environment_agents (environment_id, agent_id, position)
            VALUES (?, ?, ?)
            """,
            ((environment_id, agent, position) for position, agent in enumerate(agents)),
        )

    def _exists(self, environment_id: str) -> bool:
        return (
            self._connection.execute(
                "SELECT 1 FROM target_environments WHERE environment_id = ?",
                (environment_id,),
            ).fetchone()
            is not None
        )

    def _validate_job_references(self, job: JobDefinition) -> None:
        environment = self.get(job.launch_spec.target_environment_ref)
        if environment.project_id != job.project_id:
            raise ValueError("target environment does not belong to job project")
        missing = [
            dependency
            for dependency in job.dependencies
            if not self._job_exists(job.project_id, dependency)
        ]
        if missing:
            raise ValueError("unknown job dependencies: {}".format(", ".join(missing)))

    def _insert_job(self, job: JobDefinition) -> None:
        self._connection.execute(
            """
            INSERT INTO job_definitions (
                project_id, job_id, name, job_type, target_environment_ref,
                launch_spec_json, priority, timeout_seconds, retries,
                recovery_policy, extra_attributes, enabled, version
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                job.project_id,
                job.job_id,
                job.name,
                job.job_type,
                job.launch_spec.target_environment_ref,
                self._launch_to_json(job.launch_spec),
                job.priority,
                job.timeout_seconds,
                job.retries,
                job.recovery_policy.to_bytes(),
                job.extra_attributes,
                int(job.enabled),
                job.version,
            ),
        )

    @staticmethod
    def _add_recovery_policy_column(connection: sqlite3.Connection) -> None:
        columns = {
            row[1] for row in connection.execute(
                'PRAGMA table_info("job_definitions")'
            ).fetchall()
        }
        if "recovery_policy" not in columns:
            connection.execute(
                "ALTER TABLE job_definitions "
                "ADD COLUMN recovery_policy BLOB NOT NULL DEFAULT X''"
            )

    def _insert_dependencies(self, job: JobDefinition) -> None:
        self._connection.executemany(
            """
            INSERT INTO job_dependencies (
                project_id, job_id, depends_on_job_id, position
            ) VALUES (?, ?, ?, ?)
            """,
            (
                (job.project_id, job.job_id, dependency, position)
                for position, dependency in enumerate(job.dependencies)
            ),
        )

    def _job_exists(self, project_id: str, job_id: str) -> bool:
        with self._lock:
            return (
                self._connection.execute(
                    """
                    SELECT 1 FROM job_definitions WHERE project_id = ? AND job_id = ?
                    """,
                    (project_id, job_id),
                ).fetchone()
                is not None
            )

    def _assert_acyclic(self, project_id: str) -> None:
        rows = self._connection.execute(
            """
            SELECT job_id, depends_on_job_id FROM job_dependencies WHERE project_id = ?
            """,
            (project_id,),
        ).fetchall()
        graph: Dict[str, List[str]] = {}
        for row in rows:
            graph.setdefault(row["job_id"], []).append(row["depends_on_job_id"])
        visiting: Set[str] = set()
        visited: Set[str] = set()

        def visit(job_id: str) -> None:
            if job_id in visiting:
                raise ValueError("job dependency graph contains a cycle")
            if job_id in visited:
                return
            visiting.add(job_id)
            for dependency in graph.get(job_id, []):
                visit(dependency)
            visiting.remove(job_id)
            visited.add(job_id)

        for job_id in graph:
            visit(job_id)

    @staticmethod
    def _launch_to_json(launch: LaunchSpec) -> str:
        resources = launch.resources
        return json.dumps(
            {
                "runtime_type": launch.runtime_type.value,
                "target_environment_ref": launch.target_environment_ref,
                "execution_mode": launch.execution_mode.value,
                "image": launch.image,
                "entrypoint": launch.entrypoint,
                "command": launch.command,
                "args": launch.args,
                "env": launch.env,
                "resources": {
                    "cpu": resources.cpu,
                    "memory": resources.memory,
                    "gpu": resources.gpu,
                    "pool": resources.pool,
                    "amount": resources.amount,
                    "max_concurrent": resources.max_concurrent,
                    "lock_mode": resources.lock_mode.value,
                },
                "artifact_ref": launch.artifact_ref,
                "target_ref": launch.target_ref,
                "runtime_identity_ref": launch.runtime_identity_ref,
            },
            sort_keys=True,
        )

    @staticmethod
    def _launch_from_json(payload: str) -> LaunchSpec:
        values = json.loads(payload)
        resources = values.pop("resources")
        return LaunchSpec(
            runtime_type=RuntimeType(values.pop("runtime_type")),
            execution_mode=ExecutionMode(values.pop("execution_mode")),
            resources=RuntimeResources(
                lock_mode=LockMode(resources.pop("lock_mode")),
                **resources,
            ),
            **values,
        )
