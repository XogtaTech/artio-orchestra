"""The bus database's tables, and creating them only where they are missing.

The bus database is shared by the Master and every Agent. A deployment can
give them different PostgreSQL roles: the Master's owns the schema and runs
the DDL, and an Agent's holds only the rows it reads and writes, with no
CREATE on the schema and no table of its own. PostgreSQL refuses
``CREATE TABLE IF NOT EXISTS`` and ``CREATE INDEX IF NOT EXISTS`` from such a
role even when the object already exists, so every store asks first and
issues DDL only for a database that lacks one of its relations.

The Agent's journal tables are defined here, beside the bus's, so the Master
can create them in the bus database before an Agent without DDL rights
connects (``PostgresBus(..., agent_journal=True)``).
"""

import logging
from typing import Iterable, Sequence

from psycopg.errors import InsufficientPrivilege

LOGGER = logging.getLogger(__name__)

AGENT_EXECUTIONS_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_executions (
    message_id TEXT PRIMARY KEY,
    run_id TEXT NOT NULL,
    runtime_type TEXT NOT NULL,
    started_at TIMESTAMPTZ NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('ACTIVE', 'COMPLETED')),
    remote_handle TEXT,
    completed_at TIMESTAMPTZ,
    selected_pool TEXT,
    resume_pool TEXT,
    checkpoint_ref TEXT,
    preemption_count INTEGER NOT NULL DEFAULT 0 CHECK (preemption_count >= 0),
    preemption_reason TEXT,
    schedule_instance_id TEXT,
    attempt_id TEXT,
    attempt_number INTEGER NOT NULL DEFAULT 0,
    parent_attempt_id TEXT,
    owner TEXT NOT NULL DEFAULT '',
    lease_expires_at TIMESTAMPTZ,
    final_outcome BYTEA,
    local_job TEXT,
    cancellation BYTEA
)
"""

# How the run ended, as it goes to the outcome topic, from the moment the
# Agent knows it until it is published and the row is COMPLETED. The row stays
# ACTIVE meanwhile: an Agent before v1.7.0 that takes the dispatch would
# acknowledge a COMPLETED one, and the outcome would never arrive.
#
# local_job is what a local job came to: HELD while it is certain that it was
# not started, then its first process, as JSON. NULL says neither, and is what
# an Agent before v1.7.0 leaves: the job may have been started.
#
# cancellation is a cancellation another replica was given: only the process
# that has the job can end it and say that it is gone.
#
# owner and lease_expires_at name the Agent process that has a local job in
# hand. It renews the lease for as long as it lives.
AGENT_EXECUTIONS_NEW_COLUMNS = (
    "ALTER TABLE agent_executions ADD COLUMN IF NOT EXISTS final_outcome BYTEA, "
    "ADD COLUMN IF NOT EXISTS local_job TEXT, ADD COLUMN IF NOT EXISTS cancellation BYTEA"
)

# What the retention purge finds overdue executions by.
AGENT_EXECUTIONS_COMPLETED_INDEX = """
CREATE INDEX IF NOT EXISTS idx_agent_executions_completed_at
ON agent_executions (completed_at) WHERE status = 'COMPLETED'
"""

# The executions still under way: what the purge of managed results must spare.
AGENT_EXECUTIONS_ACTIVE_INDEX = """
CREATE INDEX IF NOT EXISTS idx_agent_executions_active
ON agent_executions (message_id) WHERE status = 'ACTIVE'
"""

AGENT_MANAGED_RESULTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_managed_results (
    handle TEXT PRIMARY KEY,
    result TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL
)
"""

AGENT_MANAGED_RESULTS_INDEX = """
CREATE INDEX IF NOT EXISTS idx_agent_managed_results_created_at
ON agent_managed_results (created_at)
"""

AGENT_CONSUMER_RETRIES_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_consumer_retries (
    consumer_group TEXT NOT NULL,
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    offset_id BIGINT NOT NULL,
    status TEXT NOT NULL CHECK (
        status IN ('RETRYING', 'COMPLETED', 'EXHAUSTED')
    ),
    attempt_count INTEGER NOT NULL CHECK (attempt_count >= 0),
    available_at TIMESTAMPTZ,
    last_error_type TEXT,
    last_error TEXT,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (consumer_group, topic, partition_id, offset_id)
)
"""

AGENT_CONSUMER_RETRIES_INDEX = """
CREATE INDEX IF NOT EXISTS idx_agent_consumer_retries_completed_at
ON agent_consumer_retries (updated_at) WHERE status = 'COMPLETED'
"""

# The jti of each identity token the Agent delivered to a run, until the
# token expires: a token is delivered to one dispatch only, by any replica.
AGENT_WORKLOAD_TOKENS_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_workload_tokens (
    jti TEXT PRIMARY KEY,
    message_id TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    delivered_at TIMESTAMPTZ NOT NULL
)
"""

# When each Agent first started with a version that keeps what its file watches
# have run for, and whether it had run jobs before.
AGENT_WATCH_AGENTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_watch_agents (
    agent_id TEXT PRIMARY KEY,
    since TIMESTAMPTZ NOT NULL,
    upgraded BOOLEAN NOT NULL
)
"""

# The jobs whose watch was looked at since, and the dispatch that asked a
# person about the files that were there before.
AGENT_WATCHED_JOBS_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_watched_jobs (
    agent_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    asked_by TEXT,
    looked_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (agent_id, project_id, job_id)
)
"""

# Each arrival of a file, and the dispatch it released; '' for one that a
# person was asked about. The key has the path's digest: a path can be longer
# than an index entry may be.
AGENT_WATCH_ARRIVALS_SCHEMA = """
CREATE TABLE IF NOT EXISTS agent_watch_arrivals (
    agent_id TEXT NOT NULL,
    project_id TEXT NOT NULL,
    job_id TEXT NOT NULL,
    path TEXT NOT NULL,
    size BIGINT NOT NULL,
    modified_ns BIGINT NOT NULL,
    message_id TEXT NOT NULL,
    taken_at TIMESTAMPTZ NOT NULL,
    seen_at TIMESTAMPTZ NOT NULL
)
"""
AGENT_WATCH_ARRIVALS_KEY = """
CREATE UNIQUE INDEX IF NOT EXISTS idx_agent_watch_arrivals_once
ON agent_watch_arrivals (agent_id, project_id, job_id, md5(path), size, modified_ns)
"""
AGENT_WATCH_ARRIVALS_MESSAGE_INDEX = """
CREATE INDEX IF NOT EXISTS idx_agent_watch_arrivals_message
ON agent_watch_arrivals (agent_id, project_id, job_id, message_id)
"""
AGENT_WATCH_ARRIVALS_SEEN_INDEX = """
CREATE INDEX IF NOT EXISTS idx_agent_watch_arrivals_seen
ON agent_watch_arrivals (seen_at)
"""

AGENT_WATCH = (
    ("agent_watch_agents", AGENT_WATCH_AGENTS_SCHEMA),
    ("agent_watched_jobs", AGENT_WATCHED_JOBS_SCHEMA),
    ("agent_watch_arrivals", AGENT_WATCH_ARRIVALS_SCHEMA),
    ("idx_agent_watch_arrivals_once", AGENT_WATCH_ARRIVALS_KEY),
    ("idx_agent_watch_arrivals_message", AGENT_WATCH_ARRIVALS_MESSAGE_INDEX),
    ("idx_agent_watch_arrivals_seen", AGENT_WATCH_ARRIVALS_SEEN_INDEX),
)

# (relation, statement) for every table and index of the Agent's journal.
AGENT_JOURNAL = (
    ("agent_executions", AGENT_EXECUTIONS_SCHEMA),
    ("idx_agent_executions_completed_at", AGENT_EXECUTIONS_COMPLETED_INDEX),
    ("idx_agent_executions_active", AGENT_EXECUTIONS_ACTIVE_INDEX),
    ("agent_managed_results", AGENT_MANAGED_RESULTS_SCHEMA),
    ("idx_agent_managed_results_created_at", AGENT_MANAGED_RESULTS_INDEX),
    ("agent_consumer_retries", AGENT_CONSUMER_RETRIES_SCHEMA),
    ("idx_agent_consumer_retries_completed_at", AGENT_CONSUMER_RETRIES_INDEX),
    ("agent_workload_tokens", AGENT_WORKLOAD_TOKENS_SCHEMA),
    *AGENT_WATCH,
)


def run_ddl(cursor, statements: Iterable[str]) -> None:
    """Run idempotent DDL in one transaction, one process at a time.

    ``IF NOT EXISTS`` does not cover two processes creating the same object at
    once: the second fails on PostgreSQL's catalog. The processes of a release
    start together, so the DDL runs under a lock, held for the one transaction
    that a string of several statements is.
    """
    connection = getattr(cursor, "connection", None)
    limit = getattr(connection, "answer_seconds", None)
    if limit is not None:
        connection.answer_seconds = None  # an index on a large table takes its time
    try:
        cursor.execute(";\n".join(
            ("SELECT pg_advisory_xact_lock(hashtext('artio-orchestra-bus-schema'))", *statements)
        ))
    finally:
        if limit is not None:
            connection.answer_seconds = limit


def relations_present(cursor, relations: Sequence[str]) -> bool:
    """True when every named relation (table or index) is visible."""
    cursor.execute(
        "SELECT count(*) FROM unnest(%s::text[]) AS r(name) WHERE to_regclass(r.name) IS NOT NULL",
        (list(relations),),
    )
    row = cursor.fetchone()
    return row is not None and int(row[0]) == len(relations)


def ensure_relations(cursor, relations: Sequence[str], statements: Iterable[str]) -> None:
    """Run the idempotent DDL only when one of its relations is missing."""
    if not relations_present(cursor, relations):
        run_ddl(cursor, statements)


def journal_keeps_outcomes(cursor) -> bool:
    """Whether agent_executions has the columns that v1.7.0 added."""
    cursor.execute(
        "SELECT count(*) FROM pg_attribute WHERE attrelid = to_regclass('agent_executions') "
        "AND attname IN ('final_outcome', 'local_job', 'cancellation') AND NOT attisdropped"
    )
    row = cursor.fetchone()
    return row is not None and int(row[0]) == 3


def ensure_journal_outcomes(cursor) -> None:
    """Add those columns to a journal from before them, or say who can."""
    if journal_keeps_outcomes(cursor):
        return
    try:
        run_ddl(cursor, (AGENT_EXECUTIONS_NEW_COLUMNS,))
    except InsufficientPrivilege:
        LOGGER.warning(
            "column final_outcome, local_job or cancellation of agent_executions is missing and this Agent's role "
            "may not add it: until a Master of this version has started, a job whose outcome cannot be published may run "
            "again, and a governed job that was waiting its turn when an Agent stopped is ended as failed"
        )


def ensure_watch_tables(cursor) -> bool:
    """Whether this Agent can keep what its file watches have run for; makes
    the tables if it may."""
    try:
        ensure_relations(cursor, [name for name, _ in AGENT_WATCH], [statement for _, statement in AGENT_WATCH])
    except InsufficientPrivilege:
        LOGGER.warning(
            "the tables of the file watches (agent_watch_arrivals) are missing and this Agent's role may not create "
            "them: start a Master of this version, run bus-agent-grants.sql again, and then restart the Agent. Until "
            "then a file that stays in its directory releases another run after a restart, and in each replica"
        )
        return False
    cursor.execute(
        "SELECT bool_and(has_table_privilege(name, privilege)) FROM "
        "unnest(ARRAY['agent_watch_agents', 'agent_watched_jobs', 'agent_watch_arrivals']) AS t(name), "
        "unnest(ARRAY['SELECT', 'INSERT', 'UPDATE', 'DELETE']) AS p(privilege)")
    row = cursor.fetchone()
    if row is not None and row[0]:
        return True
    LOGGER.warning(
        "this Agent's role may not use the tables of the file watches (agent_watch_arrivals): run "
        "bus-agent-grants.sql again, and then restart the Agent. Until then a file that stays in its directory releases another run after a "
        "restart, and in each replica")
    return False


def ensure_journal_index(cursor, name: str) -> None:
    """An Agent's own step for one of the journal's purge indexes."""
    try:
        ensure_relations(cursor, (name,), (dict(AGENT_JOURNAL)[name],))
    except InsufficientPrivilege:
        # The Master's role owns the table, and this Agent was upgraded first.
        # Only the retention purge is slower without the index.
        LOGGER.warning(
            "index %s is missing and this Agent's role may not create it; "
            "a Master of this version creates it when it starts", name,
        )
