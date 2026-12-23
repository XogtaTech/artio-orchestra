"""artio-orchestra evidence-archive: the write-once evidence archive's entry point.

export       append new governance records to each project's segment archive, and
             anchor the head of each project's audit log there
verify       restore each project from its index and segments, compare with the database,
             and count the records the archive does not hold yet ("behind by N")
reconstruct  write one project's archived records as NDJSON, read back from its segments

The master chart's evidence-archive CronJobs run export and verify on a
schedule; see docs/retention.md.
"""

import json
import os
import sys
from dataclasses import asdict
from typing import Optional

from artio_orchestra_core import secretenv
from artio_orchestra_master.audit import PostgresAuditStore, anchor_id
from artio_orchestra_master.evidence_archive import (
    EvidenceSegmentExporter,
    PostgresEvidenceArchiveLedger,
    ProjectAnchorBlockExporter,
    reconstruct_project,
)
from artio_orchestra_master.evidence_sinks import sink_for
from artio_orchestra_master.evidence_store import PostgresEvidenceStore
from artio_orchestra_master.retention import PostgresRetentionMetrics


URI_VARIABLE = "ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_URI"
RETENTION_VARIABLE = "ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_S3_RETENTION_DAYS"
PAGE_SIZE_VARIABLE = "ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_PAGE_SIZE"
MAX_BEHIND_VARIABLE = "ARTIO_ORCHESTRA_EVIDENCE_ARCHIVE_MAX_BEHIND"
DEFAULT_MAX_BEHIND = 10000


def audit_anchor_prefix(archive_uri: str) -> str:
    """Where the audit log's anchors go: beside the projects' own directories.

    A project named operator-audit keeps its segments in a subdirectory here
    called ``segments``, which no anchored project (a SHA-256) is.
    """
    return archive_uri.rstrip("/") + "/operator-audit"


def add_parser(commands) -> None:
    archive = commands.add_parser(
        "evidence-archive", help="Export, verify or reconstruct the write-once evidence archive"
    )
    archive_commands = archive.add_subparsers(dest="archive_command", required=True)
    for name in ("export", "verify", "reconstruct"):
        command = archive_commands.add_parser(name)
        command.add_argument(
            "--postgres-dsn-env",
            default="ARTIO_ORCHESTRA_POSTGRES_DSN",
            help="environment variable naming the PostgreSQL DSN; a DSN with a password "
            "is read from <NAME>_FILE (see --allow-env-secrets)",
        )
        command.add_argument(
            "--archive-uri",
            default=os.environ.get(URI_VARIABLE, ""),
            help="file:///directory or s3://bucket/prefix (default ${})".format(URI_VARIABLE),
        )
        command.add_argument(
            "--s3-retention-days",
            type=int,
            default=int(os.environ.get(RETENTION_VARIABLE, "0") or 0),
            help="S3 Object Lock compliance retention for new segments (default ${})".format(
                RETENTION_VARIABLE
            ),
        )
        if name == "reconstruct":
            command.add_argument("--project-id", required=True)
            command.add_argument(
                "--output", default="-", help="NDJSON file to write (default: standard output)"
            )
            continue
        command.add_argument(
            "--project-id",
            action="append",
            dest="project_ids",
            help="limit to this project (repeatable; default: every project)",
        )
        command.add_argument("--json", action="store_true", dest="as_json")
        if name == "verify":
            command.add_argument(
                "--max-behind",
                type=_non_negative,
                default=_non_negative(os.environ.get(MAX_BEHIND_VARIABLE, "") or str(DEFAULT_MAX_BEHIND)),
                help="fail when a project's archive is more than this many records behind the "
                "database (default ${} or {})".format(MAX_BEHIND_VARIABLE, DEFAULT_MAX_BEHIND),
            )
            command.add_argument(
                "--require-complete",
                action="store_true",
                help="fail unless every project's archive holds every record (--max-behind 0)",
            )
        if name == "export":
            command.add_argument(
                "--page-size",
                type=int,
                default=int(os.environ.get(PAGE_SIZE_VARIABLE, "1000") or 1000),
                help="records per segment, and so the most an export holds in memory "
                "(default ${} or 1000)".format(PAGE_SIZE_VARIABLE),
            )
            command.add_argument(
                "--max-segments",
                type=int,
                default=None,
                help="stop each project after this many new segments (default: drain the backlog)",
            )


def run(parsed) -> int:
    dsn = secretenv.load(parsed.postgres_dsn_env, dsn=True)
    if not dsn or not dsn.strip():
        raise ValueError("the Master's PostgreSQL DSN is required (see --postgres-dsn-env)")
    if not parsed.archive_uri:
        raise ValueError("--archive-uri (or ${}) is required".format(URI_VARIABLE))
    sink = sink_for(parsed.archive_uri, parsed.s3_retention_days or None)
    evidence = PostgresEvidenceStore(dsn)
    ledger = PostgresEvidenceArchiveLedger(dsn)
    metrics = PostgresRetentionMetrics(dsn)
    try:
        exporter = EvidenceSegmentExporter(
            evidence,
            ledger,
            sink,
            parsed.archive_uri,
            page_size=getattr(parsed, "page_size", 1000),
            metrics=metrics,
        )
        if parsed.archive_command == "reconstruct":
            return _reconstruct(ledger, sink, parsed.project_id, parsed.output)
        if parsed.archive_command == "export":
            return _export(exporter, ledger, sink, dsn, parsed)
        return _verify(exporter, parsed)
    finally:
        metrics.close()
        ledger.close()
        evidence.close()


def _anchor_audit_log(ledger, sink, dsn: str, parsed):
    """Write each audit chain's head to the archive where it has moved."""
    written, failures = 0, {}
    audits = PostgresAuditStore(dsn)
    try:
        only = {anchor_id(project_id) for project_id in parsed.project_ids or ()}
        heads = {}
        for name, stream_id, digest in audits.list_chain_heads():
            if not only or name in only:
                heads.setdefault(name, {})[stream_id] = digest
    finally:
        audits.close()
    exporter = ProjectAnchorBlockExporter(ledger, sink, audit_anchor_prefix(parsed.archive_uri))
    for name, streams in heads.items():
        try:
            written += exporter.export(name, streams) is not None
        except Exception as error:  # reported; the other projects are still anchored
            failures[name] = str(error)
    return written, failures


def _export(exporter: EvidenceSegmentExporter, ledger, sink, dsn: str, parsed) -> int:
    if parsed.project_ids:
        reports, failures = [], {}
        for project_id in parsed.project_ids:
            try:
                reports.append(exporter.export(project_id, max_segments=parsed.max_segments))
            except Exception as error:
                failures[project_id] = str(error)
    else:
        reports, failures = exporter.export_all(max_segments=parsed.max_segments)
    # After the evidence, whose export it must not hold up.
    anchored, anchor_failures = _anchor_audit_log(ledger, sink, dsn, parsed)
    if parsed.as_json:
        print(json.dumps(
            {
                "exports": [asdict(report) for report in reports],
                "failures": failures,
                "audit_anchors": {"written": anchored, "failures": anchor_failures},
            },
            indent=2, sort_keys=True,
        ))
    else:
        for report in reports:
            state = "up to date" if report.up_to_date else "{} segment(s), {} record(s)".format(
                report.segments_written, report.records_written
            )
            print("{}\t{}\tbacklog {}".format(report.project_id, state, report.backlog))
        for project_id, error in sorted(failures.items()):
            print("{}\tFAILED\t{}".format(project_id, error), file=sys.stderr)
        print("audit log: {} new anchor block(s)".format(anchored))
        for name, error in sorted(anchor_failures.items()):
            print("audit log {}\tFAILED\t{}".format(name, error), file=sys.stderr)
    return 1 if failures or anchor_failures else 0


def _non_negative(value: str) -> int:
    number = int(value)
    if number < 0:
        raise ValueError("the most records an archive may be behind cannot be negative")
    return number


def _verify(exporter: EvidenceSegmentExporter, parsed) -> int:
    if parsed.project_ids:
        results = [exporter.verify(project_id) for project_id in parsed.project_ids]
    else:
        results = exporter.verify_all()
    max_behind = 0 if parsed.require_complete else parsed.max_behind
    if parsed.as_json:
        print(json.dumps(
            [dict(asdict(result), within_limit=result.behind <= max_behind) for result in results],
            indent=2, sort_keys=True,
        ))
    else:
        for result in results:
            if not result.ok:
                state = "FAILED"
            elif result.current:
                state = "verified, current"
            else:
                state = "verified, NOT CURRENT: behind by {} record(s){}".format(
                    result.behind, "" if result.behind <= max_behind else
                    " (more than {})".format(max_behind))
            print("{}\t{}\t{} segment(s), {} record(s){}".format(
                result.project_id,
                state,
                result.segments,
                result.records,
                "" if result.ok else "\t" + str(result.error),
            ))
    return 0 if all(result.ok and result.behind <= max_behind for result in results) else 1


def _reconstruct(ledger, sink, project_id: str, output: Optional[str]) -> int:
    records = reconstruct_project(project_id, ledger.segments(project_id), sink.get)
    handle = sys.stdout if output in (None, "-") else open(output, "w", encoding="utf-8")
    try:
        for record in records:
            handle.write(json.dumps(record, sort_keys=True, separators=(",", ":")) + "\n")
    finally:
        if handle is not sys.stdout:
            handle.close()
    return 0
