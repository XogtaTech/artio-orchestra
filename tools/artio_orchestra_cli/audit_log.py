"""artio-orchestra audit-log verify: check the operator audit log's hash chains.

Each project's chain is replayed from its last purge checkpoint to its head.
With --archive-uri (or its variable) the chain is also held against the heads
``evidence-archive export`` anchored in the write-once archive, which is what
finds a log rewritten by someone with full access to the database.

The master chart runs this beside the evidence archive; see docs/retention.md.
"""

import json
import os
import sys
from dataclasses import asdict

from artio_orchestra_cli.evidence_archive import RETENTION_VARIABLE, URI_VARIABLE, audit_anchor_prefix
from artio_orchestra_core import secretenv
from artio_orchestra_master.audit import AuditVerification, PostgresAuditStore, anchor_id
from artio_orchestra_master.evidence_archive import AnchorReader
from artio_orchestra_master.evidence_sinks import sink_for


def add_parser(commands) -> None:
    command = commands.add_parser("audit-log", help="Verify the operator audit log")
    subcommands = command.add_subparsers(dest="audit_log_command", required=True)
    verify = subcommands.add_parser(
        "verify", help="replay each project's hash chain and compare it with its anchors"
    )
    verify.add_argument(
        "--postgres-dsn-env",
        default="ARTIO_ORCHESTRA_POSTGRES_DSN",
        help="environment variable naming the PostgreSQL DSN; a DSN with a password "
        "is read from <NAME>_FILE (see --allow-env-secrets)",
    )
    verify.add_argument(
        "--archive-uri",
        default=os.environ.get(URI_VARIABLE, ""),
        help="the evidence archive holding the anchors (default ${}); without it only the "
        "database is checked".format(URI_VARIABLE),
    )
    verify.add_argument(
        "--s3-retention-days",
        type=int,
        default=int(os.environ.get(RETENTION_VARIABLE, "0") or 0),
        help="as for evidence-archive (default ${})".format(RETENTION_VARIABLE),
    )
    verify.add_argument(
        "--project-id", action="append", dest="project_ids",
        help="limit to this project (repeatable; default: every project)",
    )
    verify.add_argument("--json", action="store_true", dest="as_json")


def run(parsed) -> int:
    dsn = secretenv.load(parsed.postgres_dsn_env, dsn=True)
    if not dsn or not dsn.strip():
        raise ValueError("the Master's PostgreSQL DSN is required (see --postgres-dsn-env)")
    anchors = None
    if parsed.archive_uri:
        anchors = AnchorReader(
            sink_for(parsed.archive_uri, parsed.s3_retention_days or None),
            audit_anchor_prefix(parsed.archive_uri),
        )
    store = PostgresAuditStore(dsn)
    try:
        # Listed before the database is read, so a new project is not missed.
        anchored = [] if anchors is None or parsed.project_ids else anchors.projects()
        projects = parsed.project_ids or store.chained_projects()
        results = [store.verify(project_id, anchors) for project_id in projects]
    finally:
        store.close()
    known = {anchor_id(project_id) for project_id in projects}
    results.extend(
        AuditVerification(
            project_id="(id with SHA-256 {})".format(name), ok=False,
            error="AuditChainError: the archive holds anchors for a project whose audit log is gone",
        )
        for name in anchored if name not in known
    )
    if parsed.as_json:
        print(json.dumps([asdict(result) for result in results], indent=2, sort_keys=True))
    else:
        for result in results:
            _print(result)
    return 0 if all(result.ok for result in results) else 1


def _print(result: AuditVerification) -> None:
    name = json.dumps(result.project_id)  # whatever the caller of the API sent
    if not result.ok:
        print("{}\tFAILED\t{}".format(name, result.error), file=sys.stderr)
        return
    notes = ["{} record(s) to {}".format(result.records, result.last_sequence)]
    if result.last_checkpoint is not None:
        notes.append("purged through {} by {} purge(s), the last at {} of records before {}".format(
            result.purged_through, result.checkpoints, result.last_checkpoint["purged_at"],
            result.last_checkpoint["cutoff"]))
    if result.anchored_through is None:
        notes.append("not compared with an archive")
    elif not result.anchored_through:
        notes.append("not anchored yet")
    else:
        notes.append("anchored through {}".format(result.anchored_through))
    if result.adopted_through > result.purged_through:
        notes.append("records through {} predate the chain".format(result.adopted_through))
    print("{}\tverified\t{}".format(name, "; ".join(notes)))
