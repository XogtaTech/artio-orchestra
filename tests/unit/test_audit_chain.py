"""The operator audit log's hash chain, purge checkpoints and write-once anchors."""

import json
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta, timezone

import psycopg
import pytest

from artio_orchestra_cli.app import main as cli_main
from artio_orchestra_master.audit import PostgresAuditStore, anchor_id
from artio_orchestra_master.evidence_archive import (
    AnchorReader,
    PostgresEvidenceArchiveLedger,
    ProjectAnchorBlockExporter,
)
from artio_orchestra_master.evidence_sinks import FilesystemWormSink, S3ObjectLockSink
from artio_orchestra_master.postgres_migrations import AUDIT_CHAIN_SCHEMA, COMPONENT_SCHEMAS

FAR = datetime(2100, 1, 1, tzinfo=timezone.utc)


def _fill(store, count, project_id="finance", start=1):
    return [
        store.record("request-{}".format(i), "alice", project_id, "POST", "/jobs/{}".format(i), 201)
        for i in range(start, start + count)
    ]


def _tamper(dsn, *statements):
    """What a database administrator can do: the guard trigger does not stop them."""
    with psycopg.connect(dsn) as connection:
        connection.execute("ALTER TABLE operator_audit_records DISABLE TRIGGER USER")
        for statement in statements:
            connection.execute(statement)
        connection.execute("ALTER TABLE operator_audit_records ENABLE TRIGGER USER")


def _relink(dsn, project_id="finance"):
    """Recompute every digest after an edit, as a competent forger would."""
    with psycopg.connect(dsn) as connection:
        connection.execute("ALTER TABLE operator_audit_records DISABLE TRIGGER USER")
        previous = "0" * 64
        for (sequence,) in connection.execute(
            "SELECT chain_sequence FROM operator_audit_records WHERE project_id = %s "
            "ORDER BY chain_sequence", (project_id,)).fetchall():
            [previous] = connection.execute(
                "UPDATE operator_audit_records SET previous_sha256 = %s, record_sha256 = "
                "operator_audit_digest(%s, 'operator-audit-record-v1', project_id, "
                "chain_sequence::text, audit_id, request_id, occurred_at, operator_id, method, "
                "path, status_code::text) WHERE project_id = %s AND chain_sequence = %s "
                "RETURNING record_sha256", (previous, previous, project_id, sequence)).fetchone()
        connection.execute(
            "UPDATE operator_audit_chains SET last_sha256 = %s WHERE project_id = %s",
            (previous, project_id))
        connection.execute("ALTER TABLE operator_audit_records ENABLE TRIGGER USER")


def _anchoring(dsn, tmp_path, name="archive"):
    root = tmp_path / name
    root.mkdir(exist_ok=True)
    prefix = "file://{}/operator-audit".format(root)
    sink = FilesystemWormSink(str(root))
    return ProjectAnchorBlockExporter(PostgresEvidenceArchiveLedger(dsn), sink, prefix), AnchorReader(sink, prefix)


def _anchor(store, exporter):
    heads = {}
    for name, stream, digest in store.list_chain_heads():
        heads.setdefault(name, {})[stream] = digest
    for name, streams in heads.items():
        exporter.export(name, streams)


def test_records_are_chained_per_project_and_verify(postgres_dsn) -> None:
    store = PostgresAuditStore(postgres_dsn)
    first, second = _fill(store, 2)
    # Whatever a caller can send as a project, and text beyond ASCII.
    store.record("r|1:2", "Zoë", "", "PUT", "/größe", 403)

    assert (first.sequence, second.sequence) == (1, 2)
    assert first.previous_sha256 == "0" * 64 and second.previous_sha256 == first.record_sha256
    assert store.chained_projects() == ["", "finance"]
    result = store.verify("finance")
    assert result.ok, result.error
    assert (result.records, result.last_sequence, result.last_sha256) == (2, 2, second.record_sha256)
    assert store.verify("").ok
    assert not store.verify("no-such-project").ok


@pytest.mark.parametrize(("statement", "message"), (
    ("UPDATE operator_audit_records SET operator_id = 'mallory' WHERE chain_sequence = 3", "record 3 has been altered"),
    ("UPDATE operator_audit_records SET occurred_at = '2026-01-01T00:00:00+00:00' WHERE chain_sequence = 3", "record 3 has been altered"),
    ("DELETE FROM operator_audit_records WHERE chain_sequence = 1", "record 1 is missing"),
    ("DELETE FROM operator_audit_records WHERE chain_sequence IN (2, 3)", "records 2 to 3 are missing"),
    ("DELETE FROM operator_audit_records WHERE chain_sequence > 3", "records 4 to 5 are missing"),
    ("DELETE FROM operator_audit_records", "records 1 to 5 are missing"),
    ("DELETE FROM operator_audit_chains", "no audit chain"),
))
def test_an_edit_or_deletion_is_detected(postgres_dsn, statement, message) -> None:
    store = PostgresAuditStore(postgres_dsn)
    _fill(store, 5)
    assert store.verify("finance").ok
    _tamper(postgres_dsn, statement)
    result = store.verify("finance")
    assert not result.ok and message in result.error


def test_the_database_refuses_to_change_or_delete_a_record(postgres_dsn) -> None:
    store = PostgresAuditStore(postgres_dsn)
    _fill(store, 2)
    # The DELETE is the v1.6.5 purge: a replica not yet upgraded cannot break the chain.
    for statement in ("UPDATE operator_audit_records SET path = '/'",
                      "DELETE FROM operator_audit_records WHERE occurred_at < '2100'"):
        with psycopg.connect(postgres_dsn) as connection:
            with pytest.raises(psycopg.errors.RaiseException, match="append-only"):
                connection.execute(statement)
    assert store.verify("finance").records == 2


def test_a_purge_leaves_a_checkpoint_and_the_chain_continues(postgres_dsn) -> None:
    store = PostgresAuditStore(postgres_dsn)
    records = _fill(store, 6)
    assert store.purge_before(records[4].occurred_at, limit=3) == 3
    assert store.purge_before(records[4].occurred_at, limit=3) == 1
    assert store.purge_before(records[4].occurred_at, limit=3) == 0
    _fill(store, 1, start=7)

    result = store.verify("finance")
    assert result.ok, result.error
    assert (result.records, result.purged_through, result.checkpoints) == (3, 4, 2)
    assert result.last_checkpoint["record_count"] == 1
    assert result.last_checkpoint["cutoff"] == records[4].occurred_at.isoformat()

    # Everything may go; the head still says how far the chain went.
    assert store.purge_before(FAR) == 3
    result = store.verify("finance")
    assert result.ok and result.records == 0 and result.purged_through == 7
    assert _fill(store, 1)[0].sequence == 8
    assert store.verify("finance").ok

    # A deletion after a purge does not pass for one.
    _tamper(postgres_dsn, "DELETE FROM operator_audit_records WHERE chain_sequence = 8")
    assert "record 8 is missing" in store.verify("finance").error


def test_a_purge_does_not_tidy_away_tampering(postgres_dsn, caplog) -> None:
    store = PostgresAuditStore(postgres_dsn)
    _fill(store, 4)
    _tamper(postgres_dsn, "DELETE FROM operator_audit_records WHERE chain_sequence = 2")
    assert store.purge_before(FAR) == 3
    assert "did not verify when they were purged" in caplog.text
    _fill(store, 2, start=5)
    result = store.verify("finance")
    assert not result.ok and "records 1 to 4 did not verify when they were purged" in result.error


@pytest.mark.parametrize("statement", (
    "UPDATE operator_audit_checkpoints SET purged_at = '2026-01-01T00:00:00+00:00' WHERE checkpoint = 1",
    "DELETE FROM operator_audit_checkpoints WHERE checkpoint = 1",
    "DELETE FROM operator_audit_checkpoints",
))
def test_an_altered_or_missing_checkpoint_is_detected(postgres_dsn, statement) -> None:
    store = PostgresAuditStore(postgres_dsn)
    _fill(store, 4)
    store.purge_before(FAR, limit=1)
    store.purge_before(FAR, limit=1)
    assert store.verify("finance").ok
    _tamper(postgres_dsn, statement)
    assert not store.verify("finance").ok


def test_purging_covers_several_projects_within_one_limit(postgres_dsn) -> None:
    store = PostgresAuditStore(postgres_dsn)
    _fill(store, 3, "finance")
    _fill(store, 3, "marketing")
    assert store.purge_before(FAR, limit=4) == 4
    assert store.purge_before(FAR, limit=4) == 2
    assert store.verify("finance").ok and store.verify("marketing").ok


def test_concurrent_replicas_and_purges_keep_one_unbroken_chain(postgres_dsn) -> None:
    PostgresAuditStore(postgres_dsn).close()

    def replica(number):
        store = PostgresAuditStore(postgres_dsn)  # its own connection, as a replica has
        for i in range(40):
            store.record("{}-{}".format(number, i), "alice", "finance", "POST", "/", 200)
        store.close()
        return 0

    def purger(_):
        store = PostgresAuditStore(postgres_dsn)
        purged = sum(store.purge_before(datetime.now(timezone.utc), limit=7) for _ in range(15))
        store.close()
        return purged

    def verifier(_):
        store = PostgresAuditStore(postgres_dsn)
        for _ in range(15):
            result = store.verify("finance")
            assert result.ok or "no audit chain" in result.error, result.error
        store.close()
        return 0

    with ThreadPoolExecutor(12) as pool:
        futures = [pool.submit(replica, n) for n in range(8)]
        futures += [pool.submit(purger, n) for n in range(2)]
        futures += [pool.submit(verifier, n) for n in range(2)]
        purged = sum(future.result() for future in futures)

    result = PostgresAuditStore(postgres_dsn).verify("finance")
    assert result.ok, result.error
    assert result.last_sequence == 8 * 40
    assert result.records == 8 * 40 - purged and result.purged_through == purged


def test_v165_records_are_linked_as_they_stood_at_the_upgrade(postgres_dsn) -> None:
    v165 = COMPONENT_SCHEMAS["audit"][:-len(AUDIT_CHAIN_SCHEMA)]
    insert = ("INSERT INTO operator_audit_records (audit_id, request_id, occurred_at, operator_id, "
              "project_id, method, path, status_code) VALUES (%s, 'r', %s, 'alice', %s, 'POST', '/', 201)")
    old = datetime.now(timezone.utc) - timedelta(days=20)
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute(
            "CREATE TABLE artio_orchestra_schema_versions (component TEXT PRIMARY KEY, "
            "version INTEGER NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP)")
        for statement in v165:
            connection.execute(statement)
        connection.execute("INSERT INTO artio_orchestra_schema_versions VALUES ('audit', 1)")
        for i in (2, 0, 1):
            connection.execute(insert, ("f{}".format(i), (old + timedelta(days=i)).isoformat(), "finance"))
        connection.execute(insert, ("m0", old.isoformat(), "marketing"))

    store = PostgresAuditStore(postgres_dsn)  # upgrades
    assert [(r.audit_id, r.sequence) for r in store.list_for_project("finance")] == [
        ("f2", 3), ("f1", 2), ("f0", 1)]
    result = store.verify("finance")
    assert result.ok and result.adopted_through == 3
    # A replica still running v1.6.5 inserts without knowing about the chain.
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute(insert, ("f3", datetime.now(timezone.utc).isoformat(), "finance"))
    _fill(store, 1)
    result = store.verify("finance")
    assert result.ok and (result.records, result.adopted_through) == (5, 3)
    assert store.purge_before(old + timedelta(days=1, hours=1)) == 3
    assert store.verify("finance").ok and store.verify("marketing").ok


def test_a_log_rewritten_throughout_is_found_by_its_anchors(postgres_dsn, tmp_path) -> None:
    store = PostgresAuditStore(postgres_dsn)
    exporter, anchors = _anchoring(postgres_dsn, tmp_path)
    _fill(store, 3)
    _anchor(store, exporter)
    _fill(store, 2, start=4)
    _anchor(store, exporter)
    _anchor(store, exporter)  # nothing new: no block
    result = store.verify("finance", anchors)
    assert result.ok and (result.anchors, result.anchored_through) == (2, 5)

    _tamper(postgres_dsn, "UPDATE operator_audit_records SET operator_id = 'mallory' WHERE chain_sequence = 4")
    _relink(postgres_dsn)
    assert store.verify("finance").ok  # the database agrees with itself
    result = store.verify("finance", anchors)
    assert not result.ok and "record 5 is not the one anchored" in result.error


def test_anchors_are_read_from_the_store_and_not_the_databases_index(postgres_dsn, tmp_path) -> None:
    store = PostgresAuditStore(postgres_dsn)
    exporter, anchors = _anchoring(postgres_dsn, tmp_path)
    _fill(store, 3)
    _anchor(store, exporter)
    # Truncate the log, forget the anchors, and let anchoring start over.
    _tamper(postgres_dsn, "DELETE FROM operator_audit_records WHERE chain_sequence = 3",
            "UPDATE operator_audit_chains SET last_sequence = 2, last_sha256 = "
            "(SELECT record_sha256 FROM operator_audit_records WHERE chain_sequence = 2)",
            "DELETE FROM project_anchor_blocks")
    assert store.verify("finance").ok
    _anchor(store, exporter)
    result = store.verify("finance", anchors)
    assert not result.ok and "record 3 is not the one anchored" in result.error


def test_purges_agree_with_anchors_and_a_rewritten_checkpoint_does_not(postgres_dsn, tmp_path) -> None:
    store = PostgresAuditStore(postgres_dsn)
    exporter, anchors = _anchoring(postgres_dsn, tmp_path)
    records = _fill(store, 5)
    _anchor(store, exporter)
    store.purge_before(records[2].occurred_at)
    _anchor(store, exporter)
    _fill(store, 1, start=6)
    _anchor(store, exporter)
    store.purge_before(FAR)
    result = store.verify("finance", anchors)
    assert result.ok, result.error
    assert result.purged_through == 6
    _tamper(
        postgres_dsn,
        "DELETE FROM operator_audit_checkpoints WHERE checkpoint = 2",
        "UPDATE operator_audit_checkpoints SET checkpoint_sha256 = repeat('a', 64)",
    )
    assert not store.verify("finance", anchors).ok


def test_a_lost_or_altered_anchor_block_fails(postgres_dsn, tmp_path) -> None:
    store = PostgresAuditStore(postgres_dsn)
    exporter, anchors = _anchoring(postgres_dsn, tmp_path)
    for i in range(3):
        _fill(store, 1, start=i)
        _anchor(store, exporter)
    blocks = [path for path in sorted((tmp_path / "archive").rglob("*.json"))]
    assert len(blocks) == 3
    middle = blocks[1].read_bytes()
    blocks[1].unlink()
    assert "anchor block 2 is missing" in store.verify("finance", anchors).error
    blocks[1].write_bytes(middle.replace(b"operator-audit.2", b"operator-audit.1"))
    assert "does not match its digest" in store.verify("finance", anchors).error


def test_an_interrupted_anchor_export_does_not_break_verification(postgres_dsn, tmp_path) -> None:
    store = PostgresAuditStore(postgres_dsn)
    exporter, anchors = _anchoring(postgres_dsn, tmp_path)
    _fill(store, 1)
    _anchor(store, exporter)
    _fill(store, 1)
    _anchor(store, exporter)
    with psycopg.connect(postgres_dsn) as connection:  # written, never recorded
        connection.execute("DELETE FROM project_anchor_blocks WHERE sequence = 2")
    _fill(store, 1)
    _anchor(store, exporter)
    _fill(store, 1)
    _anchor(store, exporter)
    result = store.verify("finance", anchors)
    assert result.ok, result.error
    assert result.anchors == 4


def test_cli_exports_anchors_and_verifies_against_them(postgres_dsn, tmp_path, monkeypatch, capsys) -> None:
    store = PostgresAuditStore(postgres_dsn)
    _fill(store, 2)
    _fill(store, 1, "marketing")
    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN", postgres_dsn)
    archive = "file://{}/archive".format(tmp_path)
    export = ["--allow-env-secrets", "evidence-archive", "export", "--archive-uri", archive, "--json"]
    verify = ["--allow-env-secrets", "audit-log", "verify"]

    assert cli_main(verify) == 0
    assert "not compared with an archive" in capsys.readouterr().out
    assert cli_main(verify + ["--archive-uri", archive]) == 0
    assert "not anchored yet" in capsys.readouterr().out
    assert cli_main(export) == 0
    assert json.loads(capsys.readouterr().out)["audit_anchors"] == {"failures": {}, "written": 2}
    assert cli_main(export) == 0
    assert json.loads(capsys.readouterr().out)["audit_anchors"]["written"] == 0
    assert cli_main(verify + ["--archive-uri", archive, "--json"]) == 0
    assert [r["anchored_through"] for r in json.loads(capsys.readouterr().out)] == [2, 1]

    # A project's whole log removed, chain and all: only the archive remembers it.
    _tamper(postgres_dsn, "DELETE FROM operator_audit_records WHERE project_id = 'marketing'",
            "DELETE FROM operator_audit_chains WHERE project_id = 'marketing'")
    assert cli_main(verify) == 0
    capsys.readouterr()
    assert cli_main(verify + ["--archive-uri", archive]) == 1
    captured = capsys.readouterr()
    assert anchor_id("marketing") in captured.err and '"finance"\tverified' in captured.out


def test_s3_sink_lists_every_page() -> None:
    class Client:
        def list_objects_v2(self, **arguments):
            assert (arguments["Bucket"], arguments["Prefix"]) == ("bucket", "archive/operator-audit/")
            if "ContinuationToken" not in arguments:
                return {"Contents": [{"Key": "archive/operator-audit/a"}], "IsTruncated": True,
                        "NextContinuationToken": "next"}
            return {"Contents": [{"Key": "archive/operator-audit/b"}], "IsTruncated": False}

    assert list(S3ObjectLockSink(30, client=Client()).list("s3://bucket/archive/operator-audit/")) == [
        "s3://bucket/archive/operator-audit/a", "s3://bucket/archive/operator-audit/b"]
