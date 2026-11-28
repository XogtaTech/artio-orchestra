import sqlite3
from threading import RLock

from artio_orchestra_master.postgres import PostgresConnection
from artio_orchestra_master.registry import EnvironmentRegistry, JobDefinition, TargetEnvironment


_PostgresConnection = PostgresConnection


class PostgresEnvironmentRegistry(EnvironmentRegistry):
    """PostgreSQL-backed authoritative registry for environments and jobs."""

    def __init__(self, dsn: str) -> None:
        self._connection = _PostgresConnection(dsn)
        self._lock = RLock()
        with self._connection:
            for statement in _SCHEMA:
                self._connection.execute(statement)
            self._connection.execute(
                """
                INSERT INTO artio_orchestra_schema_versions (component, version)
                VALUES (?, 2)
                ON CONFLICT(component) DO UPDATE SET
                    version = excluded.version,
                    updated_at = CURRENT_TIMESTAMP
                """,
                ("registry",),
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


_SCHEMA = (
    """
    CREATE TABLE IF NOT EXISTS artio_orchestra_schema_versions (
        component TEXT PRIMARY KEY,
        version INTEGER NOT NULL CHECK (version >= 0),
        updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
    )
    """,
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
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS environment_agents (
        environment_id TEXT NOT NULL REFERENCES target_environments(environment_id)
            ON DELETE CASCADE,
        agent_id TEXT NOT NULL,
        position INTEGER NOT NULL,
        PRIMARY KEY (environment_id, agent_id),
        UNIQUE (environment_id, position)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS delegation_grants (
        environment_id TEXT NOT NULL REFERENCES target_environments(environment_id)
            ON DELETE CASCADE,
        project_id TEXT NOT NULL,
        identity_ref TEXT NOT NULL,
        PRIMARY KEY (environment_id, identity_ref)
    )
    """,
    """
    CREATE TABLE IF NOT EXISTS job_definitions (
        project_id TEXT NOT NULL,
        job_id TEXT NOT NULL,
        name TEXT NOT NULL,
        job_type TEXT NOT NULL,
        target_environment_ref TEXT NOT NULL REFERENCES target_environments(environment_id),
        launch_spec_json TEXT NOT NULL,
        priority INTEGER NOT NULL,
        timeout_seconds INTEGER,
        retries INTEGER NOT NULL,
        recovery_policy BYTEA NOT NULL DEFAULT decode('', 'hex'),
        extra_attributes BYTEA NOT NULL,
        enabled INTEGER NOT NULL,
        version INTEGER NOT NULL CHECK (version >= 1),
        PRIMARY KEY (project_id, job_id)
    )
    """,
    """
    ALTER TABLE job_definitions
        ADD COLUMN IF NOT EXISTS recovery_policy BYTEA NOT NULL DEFAULT decode('', 'hex')
    """,
    """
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
    )
    """,
    "CREATE INDEX IF NOT EXISTS idx_target_environments_project ON target_environments(project_id)",
    "CREATE INDEX IF NOT EXISTS idx_job_definitions_environment ON job_definitions(target_environment_ref)",
)