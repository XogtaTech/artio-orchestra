from typing import Any, Callable, Mapping, Tuple

import psycopg

from artio_orchestra_master.postgres_registry import _SCHEMA as REGISTRY_SCHEMA


class PostgresMigrationError(RuntimeError):
    pass


# The operator audit log's hash chain, one per project (see audit.py).
#
# The database links each record, not the Master: a trigger numbers it and
# hashes it with its predecessor under a lock on the project's chain row, so
# any number of replicas, including ones still running an earlier version
# during an upgrade, append to one chain. A second trigger refuses to change
# a record, or to delete one no purge checkpoint covers.
AUDIT_CHAIN_SCHEMA: Tuple[str, ...] = (
    # First, so that it holds back writers and concurrent migrations.
    "ALTER TABLE operator_audit_records ADD COLUMN IF NOT EXISTS chain_sequence BIGINT",
    "ALTER TABLE operator_audit_records ADD COLUMN IF NOT EXISTS previous_sha256 TEXT",
    "ALTER TABLE operator_audit_records ADD COLUMN IF NOT EXISTS record_sha256 TEXT",
    # The head of each project's chain. adopted_through is the last record
    # that was already there when the chain was added.
    """
    CREATE TABLE IF NOT EXISTS operator_audit_chains (
        project_id TEXT PRIMARY KEY,
        last_sequence BIGINT NOT NULL,
        last_sha256 TEXT NOT NULL,
        adopted_through BIGINT NOT NULL DEFAULT 0
    )
    """,
    # One row per purge of a project: what it removed, chained to the purge
    # before it. Never deleted.
    """
    CREATE TABLE IF NOT EXISTS operator_audit_checkpoints (
        project_id TEXT NOT NULL,
        checkpoint BIGINT NOT NULL CHECK (checkpoint >= 1),
        first_sequence BIGINT NOT NULL,
        last_sequence BIGINT NOT NULL,
        last_sha256 TEXT NOT NULL,
        record_count BIGINT NOT NULL CHECK (record_count >= 1),
        intact INTEGER NOT NULL CHECK (intact IN (0, 1)),
        cutoff TEXT NOT NULL,
        purged_at TEXT NOT NULL,
        previous_sha256 TEXT NOT NULL,
        checkpoint_sha256 TEXT NOT NULL,
        PRIMARY KEY (project_id, checkpoint),
        CHECK (last_sequence >= first_sequence)
    )
    """,
    # SHA-256 over the predecessor's digest and each field as
    # <length in UTF-8 bytes>:<value>. audit.record_digest is the same rule.
    """
    CREATE OR REPLACE FUNCTION operator_audit_digest(previous TEXT, VARIADIC fields TEXT[])
    RETURNS TEXT LANGUAGE sql IMMUTABLE AS $digest$
        SELECT encode(sha256(convert_to(previous || string_agg(
            octet_length(convert_to(field, 'UTF8'))::text || ':' || field, '' ORDER BY position
        ), 'UTF8')), 'hex')
        FROM unnest(fields) WITH ORDINALITY AS entry(field, position)
    $digest$
    """,
    # Link the records already there, oldest first, as they stand now.
    """
    DO $adopt$
    DECLARE
        entry RECORD;
        current_project TEXT;
        sequence BIGINT;
        digest TEXT;
    BEGIN
        FOR entry IN
            SELECT * FROM operator_audit_records WHERE chain_sequence IS NULL
            ORDER BY project_id, occurred_at, audit_id
        LOOP
            IF current_project IS DISTINCT FROM entry.project_id THEN
                IF current_project IS NOT NULL THEN
                    INSERT INTO operator_audit_chains VALUES (current_project, sequence, digest, sequence);
                END IF;
                current_project := entry.project_id;
                sequence := 0;
                digest := repeat('0', 64);
            END IF;
            sequence := sequence + 1;
            UPDATE operator_audit_records SET
                chain_sequence = sequence,
                previous_sha256 = digest,
                record_sha256 = operator_audit_digest(
                    digest, 'operator-audit-record-v1', entry.project_id, sequence::text,
                    entry.audit_id, entry.request_id, entry.occurred_at, entry.operator_id,
                    entry.method, entry.path, entry.status_code::text)
            WHERE audit_id = entry.audit_id
            RETURNING record_sha256 INTO digest;
        END LOOP;
        IF current_project IS NOT NULL THEN
            INSERT INTO operator_audit_chains VALUES (current_project, sequence, digest, sequence);
        END IF;
    END
    $adopt$
    """,
    "ALTER TABLE operator_audit_records ALTER COLUMN chain_sequence SET NOT NULL",
    "ALTER TABLE operator_audit_records ALTER COLUMN previous_sha256 SET NOT NULL",
    "ALTER TABLE operator_audit_records ALTER COLUMN record_sha256 SET NOT NULL",
    "CREATE UNIQUE INDEX IF NOT EXISTS idx_operator_audit_chain ON operator_audit_records (project_id, chain_sequence)",
    """
    CREATE OR REPLACE FUNCTION operator_audit_link() RETURNS TRIGGER
    LANGUAGE plpgsql SET search_path FROM CURRENT AS $link$
    DECLARE
        head operator_audit_chains%ROWTYPE;
    BEGIN
        INSERT INTO operator_audit_chains (project_id, last_sequence, last_sha256)
        VALUES (NEW.project_id, 0, repeat('0', 64)) ON CONFLICT DO NOTHING;
        SELECT * INTO STRICT head FROM operator_audit_chains
        WHERE project_id = NEW.project_id FOR UPDATE;
        NEW.chain_sequence := head.last_sequence + 1;
        NEW.previous_sha256 := head.last_sha256;
        NEW.record_sha256 := operator_audit_digest(
            NEW.previous_sha256, 'operator-audit-record-v1', NEW.project_id,
            NEW.chain_sequence::text, NEW.audit_id, NEW.request_id, NEW.occurred_at,
            NEW.operator_id, NEW.method, NEW.path, NEW.status_code::text);
        UPDATE operator_audit_chains
        SET last_sequence = NEW.chain_sequence, last_sha256 = NEW.record_sha256
        WHERE project_id = NEW.project_id;
        RETURN NEW;
    END
    $link$
    """,
    "DROP TRIGGER IF EXISTS operator_audit_link ON operator_audit_records",
    """
    CREATE TRIGGER operator_audit_link BEFORE INSERT ON operator_audit_records
    FOR EACH ROW EXECUTE FUNCTION operator_audit_link()
    """,
    """
    CREATE OR REPLACE FUNCTION operator_audit_guard() RETURNS TRIGGER
    LANGUAGE plpgsql SET search_path FROM CURRENT AS $guard$
    BEGIN
        IF TG_OP = 'DELETE' AND OLD.chain_sequence <= (
            SELECT last_sequence FROM operator_audit_checkpoints
            WHERE project_id = OLD.project_id ORDER BY checkpoint DESC LIMIT 1
        ) THEN
            RETURN OLD;
        END IF;
        RAISE EXCEPTION 'operator audit records are append-only; only the retention purge removes them';
    END
    $guard$
    """,
    "DROP TRIGGER IF EXISTS operator_audit_guard ON operator_audit_records",
    """
    CREATE TRIGGER operator_audit_guard BEFORE UPDATE OR DELETE ON operator_audit_records
    FOR EACH ROW EXECUTE FUNCTION operator_audit_guard()
    """,
)


# Every process-owned Master store has one schema component: its statements,
# run in order, each idempotent.
COMPONENT_SCHEMAS: Mapping[str, Tuple[str, ...]] = {
    "governance-evidence": (
        """
        CREATE TABLE IF NOT EXISTS governance_artifacts (
            project_id TEXT NOT NULL,
            artifact_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            kind TEXT NOT NULL,
            uri TEXT NOT NULL,
            media_type TEXT NOT NULL,
            digest_algorithm TEXT NOT NULL CHECK (digest_algorithm IN ('SHA256', 'SHA384', 'SHA512')),
            digest_value TEXT NOT NULL,
            size_bytes BIGINT CHECK (size_bytes IS NULL OR size_bytes >= 0),
            schema_fingerprint TEXT,
            producer_run_id TEXT NOT NULL,
            retention_class TEXT NOT NULL,
            classification TEXT NOT NULL,
            created_at TEXT NOT NULL,
            PRIMARY KEY (project_id, artifact_id),
            UNIQUE (project_id, uri, digest_algorithm, digest_value)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS governance_evidence_events (
            project_id TEXT NOT NULL,
            event_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            causation_id TEXT,
            trace_id TEXT,
            component_name TEXT NOT NULL,
            component_version TEXT NOT NULL,
            native_run_id TEXT NOT NULL,
            environment_id TEXT NOT NULL,
            schedule_instance_id TEXT,
            attempt_id TEXT,
            attempt_number INTEGER CHECK (attempt_number IS NULL OR attempt_number >= 0),
            parent_attempt_id TEXT,
            identity_audit_handle TEXT NOT NULL,
            container_image_digest TEXT NOT NULL,
            operation_type TEXT NOT NULL,
            status TEXT NOT NULL,
            input_artifact_ids_json TEXT NOT NULL,
            output_artifact_ids_json TEXT NOT NULL,
            consumed_dataset_version_ids_json TEXT NOT NULL,
            produced_dataset_version_ids_json TEXT NOT NULL,
            native_manifest_artifact_id TEXT,
            error_code TEXT,
            error_category TEXT,
            retryable INTEGER CHECK (retryable IS NULL OR retryable IN (0, 1)),
            occurred_at TEXT NOT NULL,
            PRIMARY KEY (project_id, event_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS governance_openlineage_events (
            project_id TEXT NOT NULL,
            event_id TEXT NOT NULL,
            event_time TEXT NOT NULL,
            event_type TEXT NOT NULL CHECK (event_type IN ('START', 'RUNNING', 'COMPLETE', 'ABORT', 'FAIL', 'OTHER')),
            run_id TEXT NOT NULL,
            job_namespace TEXT NOT NULL,
            job_name TEXT NOT NULL,
            payload_json TEXT NOT NULL,
            PRIMARY KEY (project_id, event_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_governance_artifacts_run ON governance_artifacts (project_id, producer_run_id, created_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_governance_evidence_correlation ON governance_evidence_events (project_id, correlation_id, occurred_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_governance_evidence_run ON governance_evidence_events (project_id, native_run_id, occurred_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_governance_evidence_attempt ON governance_evidence_events (project_id, schedule_instance_id, attempt_number)",
        "CREATE INDEX IF NOT EXISTS idx_governance_openlineage_run ON governance_openlineage_events (project_id, run_id, event_time)",
        "CREATE INDEX IF NOT EXISTS idx_governance_openlineage_job ON governance_openlineage_events (project_id, job_namespace, job_name, event_time DESC)",
        # The archive key: the inserting transaction and one sequence shared
        # by all the governance tables. The write-once exporter pages by it; see
        # PostgresEvidenceStore.archive_page.
        "CREATE SEQUENCE IF NOT EXISTS governance_archive_seq",
        "ALTER TABLE governance_artifacts ADD COLUMN IF NOT EXISTS archive_xid xid8 NOT NULL DEFAULT pg_current_xact_id()",
        "ALTER TABLE governance_artifacts ADD COLUMN IF NOT EXISTS archive_seq BIGINT NOT NULL DEFAULT nextval('governance_archive_seq')",
        "CREATE INDEX IF NOT EXISTS idx_governance_artifacts_archive ON governance_artifacts (project_id, archive_xid, archive_seq)",
        "ALTER TABLE governance_evidence_events ADD COLUMN IF NOT EXISTS archive_xid xid8 NOT NULL DEFAULT pg_current_xact_id()",
        "ALTER TABLE governance_evidence_events ADD COLUMN IF NOT EXISTS archive_seq BIGINT NOT NULL DEFAULT nextval('governance_archive_seq')",
        "CREATE INDEX IF NOT EXISTS idx_governance_evidence_archive ON governance_evidence_events (project_id, archive_xid, archive_seq)",
        "ALTER TABLE governance_openlineage_events ADD COLUMN IF NOT EXISTS archive_xid xid8 NOT NULL DEFAULT pg_current_xact_id()",
        "ALTER TABLE governance_openlineage_events ADD COLUMN IF NOT EXISTS archive_seq BIGINT NOT NULL DEFAULT nextval('governance_archive_seq')",
        "CREATE INDEX IF NOT EXISTS idx_governance_openlineage_archive ON governance_openlineage_events (project_id, archive_xid, archive_seq)",
        # What it takes to check an accepted bundle's signature again: the
        # exact signed bytes, the signature and the key it verified with (a
        # copy, so rotating the key does not lose it). Evidence accepted
        # before this table existed has no row: its signature was not recorded.
        """
        CREATE TABLE IF NOT EXISTS governance_signed_bundles (
            project_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            bundle_sha256 TEXT NOT NULL,
            key_fingerprint TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            attempt_id TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            native_run_id TEXT NOT NULL,
            agent_id TEXT NOT NULL,
            algorithm TEXT NOT NULL,
            key_id TEXT NOT NULL,
            public_key_pem TEXT NOT NULL,
            signature TEXT NOT NULL,
            signed_payload TEXT NOT NULL,
            recorded_at TEXT NOT NULL,
            archive_xid xid8 NOT NULL DEFAULT pg_current_xact_id(),
            archive_seq BIGINT NOT NULL DEFAULT nextval('governance_archive_seq'),
            PRIMARY KEY (project_id, run_id, bundle_sha256, key_fingerprint)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_governance_signed_bundles_native_run ON governance_signed_bundles (project_id, native_run_id)",
        "CREATE INDEX IF NOT EXISTS idx_governance_signed_bundles_archive ON governance_signed_bundles (project_id, archive_xid, archive_seq)",
    ),
    "projects": (
        """
        CREATE TABLE IF NOT EXISTS projects (
            project_id TEXT PRIMARY KEY,
            tenant_id TEXT NOT NULL,
            bound_at TIMESTAMPTZ NOT NULL,
            bound_by TEXT NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_projects_tenant ON projects (tenant_id)",
    ),
    "dataset-registry": (
        """
        CREATE TABLE IF NOT EXISTS governed_datasets (
            project_id TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            name TEXT NOT NULL,
            description TEXT NOT NULL,
            owner_id TEXT NOT NULL,
            steward_id TEXT NOT NULL,
            criticality TEXT NOT NULL CHECK (criticality IN ('LOW', 'MEDIUM', 'HIGH', 'CRITICAL')),
            lifecycle_state TEXT NOT NULL CHECK (lifecycle_state IN ('DRAFT', 'ACTIVE', 'DEPRECATED', 'RETIRED')),
            classification TEXT NOT NULL,
            domain_profile TEXT,
            retention_days INTEGER CHECK (retention_days IS NULL OR retention_days > 0),
            legal_hold INTEGER NOT NULL CHECK (legal_hold IN (0, 1)),
            tags_json TEXT NOT NULL,
            residency_regions_json TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            version INTEGER NOT NULL CHECK (version >= 1),
            PRIMARY KEY (project_id, dataset_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS governed_dataset_versions (
            project_id TEXT NOT NULL,
            dataset_version_id TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            producer_run_id TEXT NOT NULL,
            schema_fingerprint TEXT NOT NULL,
            definition_version TEXT NOT NULL,
            source_window_start TEXT,
            source_window_end TEXT,
            created_at TEXT NOT NULL,
            PRIMARY KEY (project_id, dataset_version_id),
            FOREIGN KEY (project_id, dataset_id)
                REFERENCES governed_datasets(project_id, dataset_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS governed_ocds_profiles (
            project_id TEXT NOT NULL,
            dataset_id TEXT NOT NULL,
            tenant_id TEXT NOT NULL,
            ocds_version TEXT NOT NULL,
            publisher_name TEXT NOT NULL,
            publisher_uri TEXT NOT NULL,
            ocid_prefix TEXT NOT NULL,
            publication_policy_uri TEXT NOT NULL,
            license_id TEXT NOT NULL,
            base_language TEXT NOT NULL,
            extension_urls_json TEXT NOT NULL,
            field_mapping_artifact_id TEXT NOT NULL,
            codelist_mapping_artifact_id TEXT NOT NULL,
            release_packages INTEGER NOT NULL CHECK (release_packages IN (0, 1)),
            record_packages INTEGER NOT NULL CHECK (record_packages IN (0, 1)),
            api_access INTEGER NOT NULL CHECK (api_access IN (0, 1)),
            bulk_download INTEGER NOT NULL CHECK (bulk_download IN (0, 1)),
            tabular_publication INTEGER NOT NULL CHECK (tabular_publication IN (0, 1)),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            version INTEGER NOT NULL CHECK (version >= 1),
            PRIMARY KEY (project_id, dataset_id),
            FOREIGN KEY (project_id, dataset_id)
                REFERENCES governed_datasets(project_id, dataset_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_governed_datasets_tenant ON governed_datasets (tenant_id, project_id)",
        "CREATE INDEX IF NOT EXISTS idx_governed_dataset_versions_dataset ON governed_dataset_versions (project_id, dataset_id, created_at DESC)",
    ),
    "schedules": (
        """
        CREATE TABLE IF NOT EXISTS schedules (
            project_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            configuration_json TEXT NOT NULL,
            version INTEGER NOT NULL CHECK (version >= 1),
            PRIMARY KEY (project_id, job_id)
        )
        """,
    ),
    "dispatch-ledger": (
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
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_skipped_slots (
            project_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            slot TEXT NOT NULL,
            skipped_at TEXT NOT NULL,
            PRIMARY KEY (project_id, job_id, slot)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_cursors (
            project_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            last_evaluated TEXT NOT NULL,
            PRIMARY KEY (project_id, job_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_scheduler_dispatches_slot ON scheduler_dispatches (slot)",
        "CREATE INDEX IF NOT EXISTS idx_scheduler_skipped_slots_slot ON scheduler_skipped_slots (slot)",
    ),
    "scheduler-state": (
        """
        CREATE TABLE IF NOT EXISTS scheduler_events (
            project_id TEXT NOT NULL,
            event_key TEXT NOT NULL,
            occurrence_id TEXT NOT NULL,
            created_at TEXT NOT NULL,
            consumed_at TEXT,
            PRIMARY KEY (project_id, occurrence_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_outcome_messages (
            message_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            observed_at TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_job_outcomes (
            project_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            status TEXT NOT NULL,
            observed_at TEXT NOT NULL,
            exit_code INTEGER,
            PRIMARY KEY (project_id, job_id)
        )
        """,
        """
        ALTER TABLE scheduler_job_outcomes ADD COLUMN IF NOT EXISTS outputs_json TEXT NOT NULL DEFAULT '{}'
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_inflight (
            message_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            dispatched_at TEXT NOT NULL
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_signals (
            project_id TEXT NOT NULL,
            signal TEXT NOT NULL,
            produced_at TEXT NOT NULL,
            PRIMARY KEY (project_id, signal)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_resources (
            project_id TEXT NOT NULL,
            resource TEXT NOT NULL,
            capacity INTEGER NOT NULL CHECK (capacity >= 0),
            PRIMARY KEY (project_id, resource)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_resource_reservations (
            reservation_id TEXT PRIMARY KEY,
            resource TEXT NOT NULL,
            project_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            amount INTEGER NOT NULL CHECK (amount > 0),
            message_id TEXT UNIQUE,
            claimed_at TEXT NOT NULL,
            released_at TEXT
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_runs (
            project_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            status TEXT NOT NULL,
            started_at TEXT,
            ended_at TEXT,
            duration_ms INTEGER,
            exit_code INTEGER,
            error TEXT,
            metrics_json TEXT NOT NULL,
            outputs_json TEXT NOT NULL,
            artifact_refs_json TEXT NOT NULL,
            produced_datasets_json TEXT NOT NULL,
            downstream_signals_json TEXT NOT NULL,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (project_id, run_id)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS scheduler_run_attempts (
            project_id TEXT NOT NULL,
            schedule_instance_id TEXT NOT NULL,
            attempt_id TEXT NOT NULL,
            attempt_number INTEGER NOT NULL CHECK (attempt_number >= 0),
            parent_attempt_id TEXT,
            status TEXT NOT NULL,
            started_at TEXT,
            ended_at TEXT,
            duration_ms INTEGER,
            exit_code INTEGER,
            error TEXT,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (project_id, attempt_id),
            UNIQUE (project_id, schedule_instance_id, attempt_number)
        )
        """,
        # What is known about a run's evidence: whether Orchestra holds its
        # bundle, the run state artio-run reported, the bundle's delivery and
        # DQ sections (artio_orchestra_master.run_evidence).
        "ALTER TABLE scheduler_runs ADD COLUMN IF NOT EXISTS evidence_json TEXT",
        # The egress proxy (redacted host:port) the Agent reported for the run.
        "ALTER TABLE scheduler_runs ADD COLUMN IF NOT EXISTS egress_proxy TEXT",
        "CREATE INDEX IF NOT EXISTS idx_scheduler_runs_project_updated ON scheduler_runs (project_id, updated_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_scheduler_runs_job_updated ON scheduler_runs (project_id, job_id, updated_at DESC)",
        "CREATE INDEX IF NOT EXISTS idx_scheduler_runs_ended_at ON scheduler_runs (ended_at) WHERE ended_at IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_scheduler_run_attempts_root ON scheduler_run_attempts (project_id, schedule_instance_id, attempt_number)",
        "CREATE INDEX IF NOT EXISTS idx_scheduler_run_attempts_updated_at ON scheduler_run_attempts (updated_at)",
        "CREATE INDEX IF NOT EXISTS idx_scheduler_events_active ON scheduler_events (project_id, event_key, consumed_at)",
        "CREATE INDEX IF NOT EXISTS idx_scheduler_events_consumed_at ON scheduler_events (consumed_at) WHERE consumed_at IS NOT NULL",
        "CREATE INDEX IF NOT EXISTS idx_scheduler_reservations_released_at ON scheduler_resource_reservations (released_at) WHERE released_at IS NOT NULL",
        # Which scheduling units have consumed an event occurrence. Units held
        # by different scheduler replicas evaluate at different moments, so
        # one replica consuming an occurrence must not hide it from a unit
        # another replica has yet to evaluate.
        """
        CREATE TABLE IF NOT EXISTS scheduler_event_consumptions (
            project_id TEXT NOT NULL,
            occurrence_id TEXT NOT NULL,
            unit_id TEXT NOT NULL,
            consumed_at TEXT NOT NULL,
            PRIMARY KEY (project_id, occurrence_id, unit_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_scheduler_event_consumptions_consumed_at ON scheduler_event_consumptions (consumed_at)",
    ),
    "dispatch-outbox": (
        """
        CREATE TABLE IF NOT EXISTS dispatch_outbox (
            dispatch_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            topic TEXT NOT NULL,
            message_key TEXT NOT NULL,
            message_value BYTEA NOT NULL,
            created_at TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('PENDING', 'CLAIMED', 'SENT')),
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            available_at TEXT,
            claimed_at TEXT,
            sent_at TEXT,
            last_error TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_dispatch_outbox_sent_at ON dispatch_outbox (sent_at) WHERE status = 'SENT'",
    ),
    "run-requests": (
        """
        CREATE TABLE IF NOT EXISTS run_requests (
            request_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            requested_by TEXT NOT NULL,
            requested_at TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('PENDING', 'CLAIMED', 'DISPATCHED', 'REJECTED', 'CANCELLED')),
            message_id TEXT,
            correlation_id TEXT,
            dispatched_at TEXT
        )
        """,
        """
        ALTER TABLE run_requests ADD COLUMN IF NOT EXISTS parameters TEXT
        """,
        """
        ALTER TABLE run_requests ADD COLUMN IF NOT EXISTS claimed_at TEXT
        """,
        "CREATE INDEX IF NOT EXISTS idx_run_requests_settled ON run_requests (COALESCE(dispatched_at, requested_at)) WHERE status IN ('DISPATCHED', 'REJECTED', 'CANCELLED')",
    ),
    "audit": (
        """
        CREATE TABLE IF NOT EXISTS operator_audit_records (
            audit_id TEXT PRIMARY KEY,
            request_id TEXT NOT NULL,
            occurred_at TEXT NOT NULL,
            operator_id TEXT NOT NULL,
            project_id TEXT NOT NULL,
            method TEXT NOT NULL,
            path TEXT NOT NULL,
            status_code INTEGER NOT NULL
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_operator_audit_project_time ON operator_audit_records (project_id, occurred_at DESC)",
    ) + AUDIT_CHAIN_SCHEMA,
    "calendars": (
        """
        CREATE TABLE IF NOT EXISTS business_calendars (
            calendar_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            time_zone TEXT NOT NULL,
            working_weekdays_json TEXT NOT NULL,
            holidays_json TEXT NOT NULL,
            additional_business_days_json TEXT NOT NULL,
            version INTEGER NOT NULL CHECK (version >= 1)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_business_calendars_project ON business_calendars (project_id, calendar_id)",
    ),
    "post-run-actions": (
        """
        CREATE TABLE IF NOT EXISTS post_run_action_executions (
            project_id TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            action_index INTEGER NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('CLAIMED', 'COMPLETED')),
            PRIMARY KEY (project_id, correlation_id, action_index)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS post_run_action_reruns (
            project_id TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            action_index INTEGER NOT NULL,
            rerun_message_id TEXT NOT NULL,
            rerun_correlation_id TEXT NOT NULL,
            PRIMARY KEY (project_id, correlation_id, action_index),
            UNIQUE (project_id, rerun_correlation_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_post_run_action_reruns_message ON post_run_action_reruns (project_id, rerun_message_id)",
    ),
    "notifications": (
        """
        CREATE TABLE IF NOT EXISTS notification_outbox (
            notification_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            channel TEXT NOT NULL,
            subject TEXT NOT NULL,
            message TEXT NOT NULL,
            created_at TEXT NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('PENDING', 'CLAIMED', 'SENT')),
            attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (attempt_count >= 0),
            available_at TEXT,
            claimed_at TEXT,
            last_error TEXT
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_notification_outbox_sent_created_at ON notification_outbox (created_at) WHERE status = 'SENT'",
        # The last attempt went through the customer's egress proxy (redacted host:port).
        "ALTER TABLE notification_outbox ADD COLUMN IF NOT EXISTS via_proxy BOOLEAN NOT NULL DEFAULT FALSE",
        "ALTER TABLE notification_outbox ADD COLUMN IF NOT EXISTS proxy TEXT",
    ),
    "child_heartbeats": (
        """
        CREATE TABLE IF NOT EXISTS child_heartbeats (
            project_id TEXT NOT NULL,
            child_airflow_ref TEXT NOT NULL,
            agent_id TEXT NOT NULL,
            reported_at TEXT NOT NULL,
            airflow_version TEXT NOT NULL,
            executor TEXT NOT NULL,
            triggerer_enabled INTEGER NOT NULL,
            generic_dag_version TEXT NOT NULL,
            PRIMARY KEY (project_id, child_airflow_ref)
        )
        """,
        # Since when, and why, the reporting Agent takes no work.
        "ALTER TABLE child_heartbeats ADD COLUMN IF NOT EXISTS paused_since TEXT",
        "ALTER TABLE child_heartbeats ADD COLUMN IF NOT EXISTS paused_reason TEXT",
    ),
    "retention-metrics": (
        """
        CREATE TABLE IF NOT EXISTS retention_metrics (
            metric TEXT PRIMARY KEY,
            value DOUBLE PRECISION NOT NULL,
            updated_at TEXT NOT NULL
        )
        """,
    ),
    "scheduler-leader": (
        """
        CREATE TABLE IF NOT EXISTS scheduler_leader_lease (
            lease_name TEXT PRIMARY KEY,
            owner_id TEXT NOT NULL,
            acquired_at TEXT NOT NULL,
            expires_at TEXT NOT NULL
        )
        """,
        # Scheduler replicas alive now, so each can work out its fair share of
        # the scheduling units; a row whose expiry has passed is a replica
        # that has stopped.
        """
        CREATE TABLE IF NOT EXISTS scheduler_replicas (
            replica_id TEXT PRIMARY KEY,
            expires_at TEXT NOT NULL
        )
        """,
    ),
    "agent-groups": (
        """
        CREATE TABLE IF NOT EXISTS agent_groups (
            group_id TEXT PRIMARY KEY,
            project_id TEXT NOT NULL,
            version INTEGER NOT NULL CHECK (version >= 1)
        )
        """,
        # agent_id is the key: an Agent belongs to at most one group, so two
        # groups can never both claim it.
        """
        CREATE TABLE IF NOT EXISTS agent_group_members (
            agent_id TEXT PRIMARY KEY,
            group_id TEXT NOT NULL REFERENCES agent_groups(group_id) ON DELETE CASCADE,
            position INTEGER NOT NULL,
            UNIQUE (group_id, position)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_agent_groups_project ON agent_groups (project_id)",
    ),
    "consumer-retries": (
        """
        CREATE TABLE IF NOT EXISTS consumer_retries (
            consumer_group TEXT NOT NULL,
            topic TEXT NOT NULL,
            partition_id INTEGER NOT NULL,
            offset_id INTEGER NOT NULL,
            status TEXT NOT NULL CHECK (status IN ('RETRYING', 'COMPLETED', 'EXHAUSTED')),
            attempt_count INTEGER NOT NULL CHECK (attempt_count >= 0),
            available_at TEXT,
            last_error_type TEXT,
            last_error TEXT,
            updated_at TEXT NOT NULL,
            PRIMARY KEY (consumer_group, topic, partition_id, offset_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_consumer_retries_completed_at ON consumer_retries (updated_at) WHERE status = 'COMPLETED'",
    ),
    "run-trends": (
        """
        CREATE TABLE IF NOT EXISTS run_trend_events (
            project_id TEXT NOT NULL,
            correlation_id TEXT NOT NULL,
            run_id TEXT NOT NULL,
            job_id TEXT NOT NULL,
            status TEXT NOT NULL,
            duration_ms BIGINT,
            input_volume DOUBLE PRECISION,
            upstream_completion_ms DOUBLE PRECISION,
            ended_at TEXT NOT NULL,
            recorded_at TEXT NOT NULL,
            PRIMARY KEY (project_id, correlation_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_run_trend_events_job ON run_trend_events (project_id, job_id, ended_at)",
    ),
    "reports": (
        """
        CREATE TABLE IF NOT EXISTS report_definitions (
            project_id TEXT NOT NULL,
            report_id TEXT NOT NULL,
            name TEXT NOT NULL,
            columns_json TEXT NOT NULL,
            output_format TEXT NOT NULL,
            job_id TEXT,
            status TEXT,
            delivery_interval_minutes INTEGER,
            destination TEXT,
            last_delivered_at TEXT,
            PRIMARY KEY (project_id, report_id)
        )
        """,
    ),
    "workload-meter": (
        """
        CREATE TABLE IF NOT EXISTS workload_allowances (
            project_id TEXT PRIMARY KEY,
            monthly_allowance INTEGER NOT NULL CHECK (monthly_allowance >= 0)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS metered_workloads (
            project_id TEXT NOT NULL,
            dispatch_id TEXT NOT NULL,
            period TEXT NOT NULL,
            dispatched_at TEXT NOT NULL,
            PRIMARY KEY (project_id, dispatch_id)
        )
        """,
        "CREATE INDEX IF NOT EXISTS idx_metered_workloads_period ON metered_workloads (project_id, period)",
    ),
    "evidence-archive": (
        # The archive index: one row per write-once segment, in order. A row
        # is planned (state 'pending', its key range fixed) before its object
        # is written, and marked 'written' only after the sink accepts it; the
        # last written row's last key is the export cursor.
        """
        CREATE TABLE IF NOT EXISTS evidence_archive_segments (
            project_id TEXT NOT NULL,
            sequence BIGINT NOT NULL CHECK (sequence >= 1),
            after_xid BIGINT NOT NULL CHECK (after_xid >= 0),
            after_seq BIGINT NOT NULL CHECK (after_seq >= 0),
            last_xid BIGINT NOT NULL,
            last_seq BIGINT NOT NULL,
            record_count INTEGER NOT NULL CHECK (record_count >= 1),
            previous_sha256 TEXT NOT NULL,
            state TEXT NOT NULL CHECK (state IN ('pending', 'written')),
            sha256 TEXT,
            uri TEXT,
            planned_at TEXT NOT NULL,
            written_at TEXT,
            PRIMARY KEY (project_id, sequence),
            CHECK ((last_xid, last_seq) > (after_xid, after_seq)),
            CHECK (state = 'pending' OR (sha256 IS NOT NULL AND uri IS NOT NULL AND written_at IS NOT NULL))
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS chain_head_anchors (
            project_id TEXT NOT NULL,
            stream_id TEXT NOT NULL,
            chain_value TEXT NOT NULL,
            uri TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            anchored_at TEXT NOT NULL,
            PRIMARY KEY (project_id, stream_id, chain_value)
        )
        """,
        """
        CREATE TABLE IF NOT EXISTS project_anchor_blocks (
            project_id TEXT NOT NULL,
            sequence BIGINT NOT NULL CHECK (sequence >= 1),
            previous_anchor TEXT NOT NULL,
            heads_json TEXT NOT NULL,
            block_hash TEXT NOT NULL,
            uri TEXT NOT NULL,
            sha256 TEXT NOT NULL,
            anchored_at TEXT NOT NULL,
            PRIMARY KEY (project_id, sequence),
            UNIQUE (project_id, block_hash)
        )
        """,
    ),
}


# Registry is first because schedules and jobs refer to its identifiers logically.
COMPONENT_ORDER: Tuple[str, ...] = ("registry",) + tuple(COMPONENT_SCHEMAS)
COMPONENT_VERSIONS = {component: 1 for component in COMPONENT_ORDER}
COMPONENT_VERSIONS["registry"] = 2
# A component's statements are applied only when its recorded version is
# behind; every statement is idempotent, so a bump re-applies the list and
# a database created before a table or column existed gains it.
COMPONENT_VERSIONS["scheduler-state"] = 7   # scheduler_inflight; scheduler_job_outcomes.outputs_json; scheduler_event_consumptions; scheduler_runs.evidence_json; scheduler_runs.egress_proxy; idx_scheduler_run_attempts_updated_at
COMPONENT_VERSIONS["post-run-actions"] = 2  # idx_post_run_action_reruns_message
COMPONENT_VERSIONS["scheduler-leader"] = 2  # scheduler_replicas
COMPONENT_VERSIONS["run-requests"] = 4      # run_requests.parameters; run_requests.claimed_at; idx_run_requests_settled
COMPONENT_VERSIONS["dispatch-ledger"] = 3   # scheduler_skipped_slots; indexes on slot
COMPONENT_VERSIONS["consumer-retries"] = 2  # idx_consumer_retries_completed_at
COMPONENT_VERSIONS["governance-evidence"] = 3  # archive_xid, archive_seq and their indexes; governance_signed_bundles
COMPONENT_VERSIONS["audit"] = 2                # operator_audit_records hash chain, operator_audit_chains, operator_audit_checkpoints
COMPONENT_VERSIONS["evidence-archive"] = 2     # evidence_archive_segments replaces evidence_archives
COMPONENT_VERSIONS["child_heartbeats"] = 2      # child_heartbeats.paused_since, child_heartbeats.paused_reason
COMPONENT_VERSIONS["notifications"] = 2         # notification_outbox.via_proxy, notification_outbox.proxy


def migrate_postgres(
    dsn: str,
    connection_factory: Callable[..., Any] = psycopg.connect,
) -> Tuple[str, ...]:
    """Create or upgrade all Master-owned PostgreSQL schemas idempotently.

    Store implementations are migrated independently later; this catalog makes
    their schema versions durable and rejects a database newer than this code.
    """
    if not dsn.strip():
        raise ValueError("PostgreSQL DSN is required")
    with connection_factory(dsn) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS artio_orchestra_schema_versions (
                component TEXT PRIMARY KEY,
                version INTEGER NOT NULL CHECK (version >= 0),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        for component in COMPONENT_ORDER:
            _migrate(connection, component)
    return COMPONENT_ORDER


def migrate_postgres_component(
    dsn: str,
    component: str,
    connection_factory: Callable[..., Any] = psycopg.connect,
) -> None:
    if component not in COMPONENT_SCHEMAS:
        raise ValueError("unknown PostgreSQL schema component: {}".format(component))
    if not dsn.strip():
        raise ValueError("PostgreSQL DSN is required")
    with connection_factory(dsn) as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS artio_orchestra_schema_versions (
                component TEXT PRIMARY KEY,
                version INTEGER NOT NULL CHECK (version >= 0),
                updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP
            )
            """
        )
        _migrate(connection, component)


def _migrate(connection: Any, component: str) -> None:
    if _is_current(connection, component):
        return
    # The processes of a release start together, and IF NOT EXISTS does not
    # cover two of them creating one index at once: the second fails. So one
    # upgrades, and the others look again when it has finished.
    connection.execute("LOCK TABLE artio_orchestra_schema_versions IN SHARE ROW EXCLUSIVE MODE")
    if _is_current(connection, component):
        return
    statements = REGISTRY_SCHEMA if component == "registry" else COMPONENT_SCHEMAS[component]
    for statement in statements:
        connection.execute(statement)
    connection.execute(
        """
        INSERT INTO artio_orchestra_schema_versions (component, version)
        VALUES (%s, %s)
        ON CONFLICT(component) DO UPDATE SET
            version = EXCLUDED.version,
            updated_at = CURRENT_TIMESTAMP
        """,
        (component, COMPONENT_VERSIONS[component]),
    )


def _is_current(connection: Any, component: str) -> bool:
    supported_version = COMPONENT_VERSIONS[component]
    row = connection.execute(
        "SELECT version FROM artio_orchestra_schema_versions WHERE component = %s",
        (component,),
    ).fetchone()
    if row is not None and int(row[0]) > supported_version:
        raise PostgresMigrationError(
            "{} schema version {} is newer than supported version {}".format(
                component, row[0], supported_version
            )
        )
    return row is not None and int(row[0]) == supported_version
