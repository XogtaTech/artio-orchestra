-- The rows an Agent's role may touch in the bus database, and nothing else.
--
-- The Master's role owns the bus database and creates every table in it
-- (the bus's, and the Agents' journal: PostgresBus(..., agent_journal=True)),
-- so run this after the Master has started once, as that owner or a
-- superuser:
--
--   psql -v agent_role=artio_orchestra_agent -f bus-agent-grants.sql <bus database>
--
-- It starts from nothing each time, so a re-run also takes back a privilege
-- granted by hand. The Agent can then claim work, keep its journal and
-- report outcomes; it cannot create, alter or drop anything, delete or
-- rewrite a published message, or read a table of the Master's.
\set ON_ERROR_STOP on
-- All or nothing: run too early, before a table is there, it leaves the grants
-- as they were.
BEGIN;
REVOKE ALL ON ALL TABLES IN SCHEMA public FROM :"agent_role";
REVOKE ALL ON ALL SEQUENCES IN SCHEMA public FROM :"agent_role";
REVOKE CREATE ON SCHEMA public FROM :"agent_role";
GRANT USAGE ON SCHEMA public TO :"agent_role";
-- Publish (outcomes, heartbeats) and read. The sequence is for the trigger
-- that numbers a message as it is published. An Agent before v1.6.7 locks a
-- record's row to claim it, which PostgreSQL allows only to a role that may
-- update at least one column; published_at is the one granted, so a topic, key
-- or payload cannot be rewritten.
GRANT SELECT, INSERT ON artio_orchestra_bus_messages TO :"agent_role";
GRANT UPDATE (published_at) ON artio_orchestra_bus_messages TO :"agent_role";
GRANT USAGE ON SEQUENCE artio_orchestra_bus_messages_offset_id_seq TO :"agent_role";
-- A consumer group's committed offset and its claims.
GRANT SELECT, INSERT, UPDATE ON artio_orchestra_bus_offsets TO :"agent_role";
GRANT SELECT, INSERT, UPDATE, DELETE ON artio_orchestra_bus_leases TO :"agent_role";
-- The Agent's own journal, which it also purges.
GRANT SELECT, INSERT, UPDATE, DELETE ON agent_executions, agent_managed_results, agent_consumer_retries TO :"agent_role";
-- What its file watches have run for.
GRANT SELECT, INSERT, UPDATE, DELETE ON agent_watch_agents, agent_watched_jobs, agent_watch_arrivals TO :"agent_role";
-- The jti of each identity token delivered, until it expires (replay refusal).
GRANT SELECT, INSERT, DELETE ON agent_workload_tokens TO :"agent_role";
COMMIT;
