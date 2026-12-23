"""artio-orchestra signed-bundle: a run's signed evidence bundle as a file.

export  write one run's bundle, signature and public key to a self-contained file
verify  check such a file offline, against the signer's key obtained separately

``verify`` opens no database and no network connection. The file's own copy
of the key proves nothing about who signed it, so ``verify`` requires
--public-key or --key-fingerprint. See docs/governance-handoff.md.
"""

import json
import os
import sys
from pathlib import Path

from artio_orchestra_core import secretenv, signed_bundle
from artio_orchestra_master.evidence_store import PostgresEvidenceStore


MAXIMUM_FILE_BYTES = 256 * 1024 * 1024


def add_parser(commands) -> None:
    command = commands.add_parser(
        "signed-bundle", help="Export a run's signed evidence bundle, or verify one offline"
    )
    subcommands = command.add_subparsers(dest="signed_bundle_command", required=True)
    export = subcommands.add_parser("export", help="write one run's signed bundle to a file")
    export.add_argument(
        "--postgres-dsn-env",
        default="ARTIO_ORCHESTRA_POSTGRES_DSN",
        help="environment variable naming the PostgreSQL DSN; a DSN with a password "
        "is read from <NAME>_FILE (see --allow-env-secrets)",
    )
    export.add_argument("--project-id", required=True)
    export.add_argument(
        "--run-id", required=True, help="Orchestra's run id, or the producer's own (native_run_id)"
    )
    export.add_argument(
        "--bundle-sha256", help="which bundle, when the run has more than one (one per attempt)"
    )
    export.add_argument("--output", default="-", help="file to write (default: standard output)")
    verify = subcommands.add_parser("verify", help="check an exported file; needs no database")
    verify.add_argument("file", type=Path)
    trusted = verify.add_mutually_exclusive_group(required=True)
    trusted.add_argument(
        "--public-key", type=Path, help="the signer's Ed25519 public key (PEM), not taken from the file"
    )
    trusted.add_argument(
        "--key-fingerprint", help="the signer's key fingerprint, sha256:<hex>, not taken from the file"
    )
    verify.add_argument("--json", action="store_true", dest="as_json")


def run(parsed) -> int:
    return _export(parsed) if parsed.signed_bundle_command == "export" else _verify(parsed)


def _export(parsed) -> int:
    dsn = secretenv.load(parsed.postgres_dsn_env, dsn=True)
    if not dsn or not dsn.strip():
        raise ValueError("the Master's PostgreSQL DSN is required (see --postgres-dsn-env)")
    store = PostgresEvidenceStore(dsn)
    try:
        records = store.signed_bundles(parsed.project_id, parsed.run_id)
        if not records:
            raise ValueError(
                "signature not recorded: run {} has evidence, but it was accepted before "
                "signatures were kept or was registered through the API".format(parsed.run_id)
                if store.has_evidence(parsed.project_id, parsed.run_id)
                else "run {} has no evidence in project {}".format(parsed.run_id, parsed.project_id)
            )
    finally:
        store.close()
    if parsed.bundle_sha256:
        records = [item for item in records if item.bundle_sha256 == parsed.bundle_sha256.lower()]
        if not records:
            raise ValueError("run {} has no bundle with that digest".format(parsed.run_id))
    if len(records) > 1:
        raise ValueError(
            "run {} has {} signed bundles; choose one with --bundle-sha256:\n{}".format(
                parsed.run_id, len(records), "\n".join(
                    "  {}  recorded {}  attempt {}  key {}".format(
                        item.bundle_sha256, item.recorded_at, item.attempt_id or "-", item.key_id)
                    for item in records
                ))
        )
    [record] = records
    record.check()  # an altered row is refused here, not handed to an auditor
    data = signed_bundle.encode(record)
    if parsed.output == "-":
        sys.stdout.write(data.decode("ascii"))
        return 0
    Path(parsed.output).write_bytes(data)
    print("wrote {}: bundle {}, signed by {} ({})".format(
        parsed.output, record.bundle_sha256, record.key_id, record.key_fingerprint))
    return 0


def _verify(parsed) -> int:
    if os.path.getsize(parsed.file) > MAXIMUM_FILE_BYTES:
        raise ValueError("{} is larger than a signed bundle".format(parsed.file))
    record = signed_bundle.verify_file(
        parsed.file.read_bytes(),
        public_key=None if parsed.public_key is None else parsed.public_key.read_bytes(),
        key_fingerprint=parsed.key_fingerprint,
    )
    bundle = json.loads(record.signed_payload)
    report = {
        "verified": True,
        "key_fingerprint": record.key_fingerprint,
        "bundle_sha256": record.bundle_sha256,
        "signed": {name: bundle.get(name) for name in ("project_id", "dataset_id", "native_run_id")},
        "not_signed": {
            "key_id": record.key_id, "run_id": record.run_id, "attempt_id": record.attempt_id,
            "agent_id": record.agent_id, "recorded_at": record.recorded_at,
        },
    }
    if parsed.as_json:
        print(json.dumps(report, indent=2, sort_keys=True))
        return 0
    # json.dumps: the file's text is untrusted, and must not reach a terminal raw.
    print("signature verified")
    print("  signed with key  {}".format(record.key_fingerprint))
    print("  bundle sha256    {}".format(record.bundle_sha256))
    for name, value in report["signed"].items():
        print("  {:<15}  {}".format(name, json.dumps(value)))
    print("the Master's own notes, not covered by the signature:")
    for name, value in report["not_signed"].items():
        print("  {:<15}  {}".format(name, json.dumps(value)))
    return 0
