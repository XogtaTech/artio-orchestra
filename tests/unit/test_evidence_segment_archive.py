"""The write-once evidence archive: bounded segments, a durable cursor, an index.

Every test runs against real PostgreSQL (the archive key is a PostgreSQL
transaction id) and a private schema.
"""

import base64
import hashlib
import json
import os
import stat
import tracemalloc
from datetime import datetime, timezone

import psycopg
import pytest

from artio_orchestra_cli.app import main as cli_main
from artio_orchestra_master.evidence_archive import (
    EvidenceSegmentExporter,
    PostgresEvidenceArchiveLedger,
    reconstruct_project,
)
from artio_orchestra_master.evidence_sinks import (
    FilesystemWormSink,
    S3ObjectLockSink,
    WormViolation,
)
from artio_orchestra_master.evidence_store import PostgresEvidenceStore
from artio_orchestra_master.postgres_migrations import migrate_postgres_component
from artio_orchestra_master.retention import PostgresRetentionMetrics


AT = datetime(2026, 12, 20, 9, 0, tzinfo=timezone.utc)
PREFIX = "worm://evidence"


class MemoryWormSink:
    """An object store that refuses to change an object once written."""

    def __init__(self, fail_on_put=None, fail_after_store=False):
        self.objects = {}
        self.puts = []
        self._fail_on_put = fail_on_put
        self._fail_after_store = fail_after_store

    def put_if_absent(self, uri, payload, *, sha256, object_lock):
        assert object_lock is True
        assert hashlib.sha256(payload).hexdigest() == sha256
        self.puts.append(uri)
        crash = self._fail_on_put is not None and len(self.puts) == self._fail_on_put
        if crash and not self._fail_after_store:
            raise ConnectionError("sink went away before storing")
        if uri in self.objects:
            if self.objects[uri] != payload:
                raise WormViolation(uri)
        else:
            self.objects[uri] = bytes(payload)
        if crash:
            raise ConnectionError("sink went away after storing")

    def get(self, uri):
        return self.objects[uri]


class DigestOnlySink:
    """Keeps nothing but digests, so the exporter's own memory is what is measured."""

    def __init__(self):
        self.digests = {}

    def put_if_absent(self, uri, payload, *, sha256, object_lock):
        self.digests[uri] = sha256


def _seed(dsn, project_id, start, count, connection=None):
    """Insert ``count`` records of each kind, numbered from ``start``."""
    migrate_postgres_component(dsn, "governance-evidence")
    statements = (
        """
        INSERT INTO governance_artifacts (
            project_id, artifact_id, tenant_id, kind, uri, media_type, digest_algorithm,
            digest_value, size_bytes, schema_fingerprint, producer_run_id, retention_class,
            classification, created_at)
        SELECT %(p)s, 'artifact-' || lpad(i::text, 8, '0'), 'xogta', 'table',
               's3://lake/' || %(p)s || '/' || i, 'application/x-parquet', 'SHA256',
               md5(i::text) || md5(i::text), i, NULL, 'run-' || i, 'standard', 'internal',
               '2026-12-01T00:00:00+00:00'
        FROM generate_series(%(start)s::int, %(end)s::int) AS i
        """,
        """
        INSERT INTO governance_evidence_events (
            project_id, event_id, tenant_id, correlation_id, component_name, component_version,
            native_run_id, environment_id, identity_audit_handle, container_image_digest,
            operation_type, status, input_artifact_ids_json, output_artifact_ids_json,
            consumed_dataset_version_ids_json, produced_dataset_version_ids_json, occurred_at)
        SELECT %(p)s, 'event-' || lpad(i::text, 8, '0'), 'xogta', 'correlation-' || i,
               'artio-etl', '1.0.0', 'run-' || i, 'production', 'audit-' || i,
               'sha256:' || md5(i::text), 'DELIVER', 'SUCCEEDED',
               '["artifact-' || lpad(i::text, 8, '0') || '"]', '[]', '[]', '[]',
               '2026-12-01T00:00:00+00:00'
        FROM generate_series(%(start)s::int, %(end)s::int) AS i
        """,
        """
        INSERT INTO governance_openlineage_events (
            project_id, event_id, event_time, event_type, run_id, job_namespace, job_name,
            payload_json)
        SELECT %(p)s, md5('lineage-' || i), '2026-12-01T00:00:00Z', 'COMPLETE', 'run-' || i,
               'artio', 'job-' || i,
               '{"eventType":"COMPLETE","run":{"runId":"run-' || i || '"}}'
        FROM generate_series(%(start)s::int, %(end)s::int) AS i
        """,
    )
    parameters = {"p": project_id, "start": start, "end": start + count - 1}
    if connection is not None:
        for statement in statements:
            connection.execute(statement, parameters)
        return
    with psycopg.connect(dsn) as owned:
        for statement in statements:
            owned.execute(statement, parameters)


def _stores(dsn, sink, page_size=50, metrics=None):
    evidence = PostgresEvidenceStore(dsn)
    ledger = PostgresEvidenceArchiveLedger(dsn)
    return evidence, ledger, EvidenceSegmentExporter(
        evidence, ledger, sink, PREFIX, page_size=page_size, metrics=metrics
    )


def _database_records(evidence, project_id):
    """Every record in the database, in archive order, read independently of the exporter."""
    page = evidence.archive_page(
        project_id, (0, 0), 10 ** 7, horizon=evidence.archive_horizon()
    )
    return [entry for _, entry in page]


def _identities(records):
    return [
        (entry["kind"], entry["record"].get("artifact_id")
         or entry["record"].get("event_id")
         or entry["record"]["run"]["runId"])
        for entry in records
    ]


def _peak_export_bytes(dsn, records_per_kind, page_size):
    _seed(dsn, "finance", 1, records_per_kind)
    evidence, ledger, exporter = _stores(dsn, DigestOnlySink(), page_size=page_size)
    tracemalloc.start()
    try:
        report = exporter.export("finance", AT)
        _, peak = tracemalloc.get_traced_memory()
    finally:
        tracemalloc.stop()
    assert report.records_written == 3 * records_per_kind
    assert report.segments_written == -(-3 * records_per_kind // page_size)
    assert report.backlog == 0
    return peak


def test_peak_export_memory_is_bounded_by_the_page_not_the_history(postgres_schema) -> None:
    page_size = 100
    _peak_export_bytes(postgres_schema(), 50, page_size)  # warm imports and caches
    small = _peak_export_bytes(postgres_schema(), 1_000, page_size)
    large = _peak_export_bytes(postgres_schema(), 10_000, page_size)

    # Ten times the history; a full-history export would need about ten
    # times the memory. A paged one needs the same.
    assert large < small * 1.5, (small, large)


def test_nothing_new_is_detected_without_reading_a_page(postgres_dsn) -> None:
    _seed(postgres_dsn, "finance", 1, 120)
    sink = MemoryWormSink()
    evidence, ledger, exporter = _stores(postgres_dsn, sink)
    assert exporter.export("finance", AT).segments_written == 8

    pages = []
    read_page = evidence.archive_page
    evidence.archive_page = lambda *a, **k: pages.append(a) or read_page(*a, **k)
    puts_before = len(sink.puts)

    report = exporter.export("finance", AT)

    assert report.up_to_date is True
    assert report.segments_written == 0 and report.backlog == 0
    assert pages == []
    assert len(sink.puts) == puts_before


def test_export_appends_only_new_records_as_new_segments(postgres_dsn) -> None:
    sink = MemoryWormSink()
    evidence, ledger, exporter = _stores(postgres_dsn, sink, page_size=50)
    _seed(postgres_dsn, "finance", 1, 40)
    first = exporter.export("finance", AT)
    before = dict(sink.objects)
    _seed(postgres_dsn, "finance", 41, 10)
    second = exporter.export("finance", AT)

    assert (first.records_written, second.records_written) == (120, 30)
    # Earlier objects are untouched; the new records went into new ones.
    assert {uri: sink.objects[uri] for uri in before} == before
    assert len(sink.objects) == len(before) + second.segments_written
    assert len(sink.puts) == len(sink.objects)


@pytest.mark.parametrize("fail_after_store", (False, True), ids=("before-store", "after-store"))
def test_resumed_export_reconstructs_every_record_once(postgres_dsn, fail_after_store) -> None:
    _seed(postgres_dsn, "finance", 1, 100)
    sink = MemoryWormSink(fail_on_put=3, fail_after_store=fail_after_store)
    evidence, ledger, exporter = _stores(postgres_dsn, sink, page_size=40)

    with pytest.raises(ConnectionError):
        exporter.export("finance", AT)
    pending = ledger.last_segment("finance")
    assert (pending.sequence, pending.state) == (3, "pending")
    stored_before_resume = dict(sink.objects)

    # More evidence arrives before the export is resumed, by a new process.
    _seed(postgres_dsn, "finance", 101, 30)
    evidence2, ledger2, resumed = _stores(postgres_dsn, sink, page_size=40)
    report = resumed.export("finance", AT)

    assert report.backlog == 0
    assert all(segment.state == "written" for segment in ledger2.segments("finance"))
    restored = list(reconstruct_project("finance", ledger2.segments("finance"), sink.get))
    expected = _database_records(evidence2, "finance")
    assert len(expected) == 390
    assert restored == expected
    assert len(set(_identities(restored))) == len(restored)
    # Write-once: whatever was stored before the crash is byte-identical now.
    assert {uri: sink.objects[uri] for uri in stored_before_resume} == stored_before_resume
    assert resumed.verify("finance", AT).ok


def test_rows_of_an_open_transaction_are_not_skipped(postgres_dsn) -> None:
    sink = MemoryWormSink()
    evidence, ledger, exporter = _stores(postgres_dsn, sink, page_size=7)
    _seed(postgres_dsn, "finance", 1, 5)
    with psycopg.connect(postgres_dsn) as slow:
        # This transaction takes its archive sequence numbers first and commits last.
        _seed(postgres_dsn, "finance", 100, 3, connection=slow)
        _seed(postgres_dsn, "finance", 200, 3)
        early = exporter.export("finance", AT)
        assert early.records_written == 15
        assert early.backlog == 9  # the open transaction's rows are not yet visible
    # The slow transaction has committed; its rows sort after the cursor.
    late = exporter.export("finance", AT)

    assert late.records_written == 18 and late.backlog == 0
    restored = list(reconstruct_project("finance", ledger.segments("finance"), sink.get))
    assert restored == _database_records(evidence, "finance")
    assert len(restored) == 33
    assert exporter.verify("finance", AT).ok


def test_written_segments_are_never_rewritten(postgres_dsn) -> None:
    sink = MemoryWormSink()
    evidence, ledger, exporter = _stores(postgres_dsn, sink, page_size=25)
    history = {}
    for batch in range(4):
        _seed(postgres_dsn, "finance", batch * 20 + 1, 20)
        exporter.export("finance", AT)
        for uri, payload in sink.objects.items():
            assert history.setdefault(uri, payload) == payload
    assert len(sink.puts) == len(set(sink.puts)) == len(sink.objects)
    segments = list(ledger.segments("finance"))
    assert [segment.sequence for segment in segments] == list(range(1, len(segments) + 1))
    for previous, segment in zip(segments, segments[1:], strict=False):
        assert segment.after == previous.last
        assert segment.previous_sha256 == previous.sha256


def test_verification_reports_a_tampered_or_missing_segment(postgres_dsn) -> None:
    _seed(postgres_dsn, "finance", 1, 30)
    metrics = PostgresRetentionMetrics(postgres_dsn)
    sink = MemoryWormSink()
    evidence, ledger, exporter = _stores(postgres_dsn, sink, page_size=20, metrics=metrics)
    exporter.export("finance", AT)
    assert exporter.verify("finance", AT).ok
    assert 'artio_orchestra_evidence_archive_restore_verified{project="finance"} 1' in metrics.prometheus()

    uri = next(iter(sink.objects))
    sink.objects[uri] = sink.objects[uri].replace(b"artifact-00000001", b"artifact-99999999")
    result = exporter.verify("finance", AT)
    assert not result.ok and "digest does not verify" in result.error
    assert 'artio_orchestra_evidence_archive_restore_verified{project="finance"} 0' in metrics.prometheus()

    del sink.objects[uri]
    assert not exporter.verify("finance", AT).ok


def test_verification_reports_an_archive_behind_the_database_as_not_current(postgres_dsn) -> None:
    _seed(postgres_dsn, "finance", 1, 10)
    metrics = PostgresRetentionMetrics(postgres_dsn)
    evidence, ledger, exporter = _stores(postgres_dsn, MemoryWormSink(), page_size=20, metrics=metrics)
    exporter.export("finance", AT)
    result = exporter.verify("finance", AT)
    assert result.ok and result.current and result.behind == 0

    _seed(postgres_dsn, "finance", 11, 5)
    result = exporter.verify("finance", AT)

    # What is archived still matches; the archive just does not hold it all.
    assert result.ok
    assert not result.current
    assert result.behind == 15
    assert 'artio_orchestra_evidence_archive_behind_records{project="finance"} 15' in metrics.prometheus()


def test_cli_verify_fails_an_archive_behind_beyond_the_limit_or_when_completeness_is_required(
    postgres_dsn, tmp_path, monkeypatch, capsys
) -> None:
    _seed(postgres_dsn, "finance", 1, 4)
    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN", postgres_dsn)
    archive = "file://{}/archive".format(tmp_path)
    common = ["--allow-env-secrets", "evidence-archive"]
    assert cli_main(common + ["export", "--archive-uri", archive]) == 0
    capsys.readouterr()
    assert cli_main(common + ["verify", "--archive-uri", archive, "--require-complete"]) == 0
    assert "verified, current" in capsys.readouterr().out

    _seed(postgres_dsn, "finance", 5, 2)  # six records the archive does not hold
    assert cli_main(common + ["verify", "--archive-uri", archive]) == 0
    assert "NOT CURRENT: behind by 6 record(s)" in capsys.readouterr().out
    assert cli_main(common + ["verify", "--archive-uri", archive, "--require-complete"]) == 1
    capsys.readouterr()
    assert cli_main(common + ["verify", "--archive-uri", archive, "--max-behind", "5", "--json"]) == 1
    [result] = json.loads(capsys.readouterr().out)
    assert result["ok"] and not result["current"]
    assert result["behind"] == 6 and not result["within_limit"]
    monkeypatch.setenv("ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_MAX_BEHIND", "6")
    assert cli_main(common + ["verify", "--archive-uri", archive]) == 0


def test_export_publishes_last_success_and_backlog_metrics(postgres_dsn) -> None:
    _seed(postgres_dsn, "finance", 1, 30)
    metrics = PostgresRetentionMetrics(postgres_dsn)
    evidence, ledger, exporter = _stores(postgres_dsn, MemoryWormSink(), page_size=20, metrics=metrics)

    report = exporter.export("finance", AT, max_segments=2)

    assert report.backlog == 50
    text = metrics.prometheus()
    assert 'artio_orchestra_evidence_archive_backlog_records{project="finance"} 50' in text
    assert 'artio_orchestra_evidence_archive_last_success_timestamp_seconds{{project="finance"}} {}'.format(
        int(AT.timestamp())
    ) in text
    exporter.export("finance", AT)
    assert 'artio_orchestra_evidence_archive_backlog_records{project="finance"} 0' in metrics.prometheus()


def test_one_exporter_per_project(postgres_dsn) -> None:
    _seed(postgres_dsn, "finance", 1, 5)
    first = PostgresEvidenceArchiveLedger(postgres_dsn)
    evidence, ledger, exporter = _stores(postgres_dsn, MemoryWormSink())
    with first.project_lock("finance"):
        with pytest.raises(RuntimeError, match="another evidence archive export"):
            exporter.export("finance", AT)
    assert exporter.export("finance", AT).records_written == 15


def test_filesystem_sink_is_write_once(tmp_path) -> None:
    sink = FilesystemWormSink(str(tmp_path))
    uri = "file://{}/finance/segments/1.ndjson".format(tmp_path)
    payload = b"evidence\n"
    digest = hashlib.sha256(payload).hexdigest()

    sink.put_if_absent(uri, payload, sha256=digest, object_lock=True)
    sink.put_if_absent(uri, payload, sha256=digest, object_lock=True)
    path = tmp_path / "finance" / "segments" / "1.ndjson"
    assert stat.S_IMODE(os.stat(path).st_mode) == 0o444
    other = b"altered\n"
    with pytest.raises(WormViolation):
        sink.put_if_absent(uri, other, sha256=hashlib.sha256(other).hexdigest(), object_lock=True)
    with pytest.raises(ValueError, match="digest"):
        sink.put_if_absent(uri + "x", payload, sha256="0" * 64, object_lock=True)
    with pytest.raises(ValueError, match="outside"):
        sink.put_if_absent("file:///etc/evidence", payload, sha256=digest, object_lock=True)
    assert sink.get(uri) == payload
    assert sorted(entry.name for entry in path.parent.iterdir()) == ["1.ndjson"]


def test_s3_sink_uses_object_lock_and_refuses_replacement() -> None:
    class PreconditionFailed(Exception):
        response = {"Error": {"Code": "PreconditionFailed"}}

    class Body:
        def __init__(self, data):
            self._data = data

        def read(self):
            return self._data

    class Client:
        def __init__(self):
            self.objects, self.calls = {}, []

        def put_object(self, **arguments):
            self.calls.append(arguments)
            key = (arguments["Bucket"], arguments["Key"])
            if key in self.objects:
                raise PreconditionFailed()
            self.objects[key] = arguments["Body"]

        def get_object(self, Bucket, Key):
            return {"Body": Body(self.objects[(Bucket, Key)])}

    client = Client()
    sink = S3ObjectLockSink(2555, client=client, clock=lambda: AT)
    payload = b"segment\n"
    digest = hashlib.sha256(payload).hexdigest()
    uri = "s3://evidence-bucket/archive/finance/segments/1.ndjson"

    sink.put_if_absent(uri, payload, sha256=digest, object_lock=True)
    sink.put_if_absent(uri, payload, sha256=digest, object_lock=True)
    call = client.calls[0]
    assert call["IfNoneMatch"] == "*"
    assert call["ObjectLockMode"] == "COMPLIANCE"
    assert (call["ObjectLockRetainUntilDate"] - AT).days == 2555
    assert base64.b64decode(call["ChecksumSHA256"]).hex() == digest
    client.objects[("evidence-bucket", "archive/finance/segments/1.ndjson")] = b"other"
    with pytest.raises(WormViolation):
        sink.put_if_absent(uri, payload, sha256=digest, object_lock=True)


def test_cli_exports_verifies_and_reconstructs(postgres_dsn, tmp_path, monkeypatch, capsys) -> None:
    _seed(postgres_dsn, "finance", 1, 12)
    _seed(postgres_dsn, "marketing", 1, 4)
    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN", postgres_dsn)
    archive = "file://{}/archive".format(tmp_path)
    common = ["--allow-env-secrets", "evidence-archive"]

    assert cli_main(common + ["export", "--archive-uri", archive, "--page-size", "10", "--json"]) == 0
    exports = json.loads(capsys.readouterr().out)["exports"]
    assert {(e["project_id"], e["records_written"]) for e in exports} == {
        ("finance", 36), ("marketing", 12)
    }
    assert cli_main(common + ["export", "--archive-uri", archive, "--json"]) == 0
    assert all(e["up_to_date"] for e in json.loads(capsys.readouterr().out)["exports"])

    assert cli_main(common + ["verify", "--archive-uri", archive, "--json"]) == 0
    assert all(result["ok"] for result in json.loads(capsys.readouterr().out))

    output = tmp_path / "finance.ndjson"
    assert cli_main(common + [
        "reconstruct", "--archive-uri", archive, "--project-id", "finance", "--output", str(output)
    ]) == 0
    restored = [json.loads(line) for line in output.read_text().splitlines()]
    assert restored == _database_records(PostgresEvidenceStore(postgres_dsn), "finance")
