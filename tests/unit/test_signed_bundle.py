"""An accepted bundle's signature is kept, archived, exported and verified offline."""

import hashlib
import json
import shutil
import subprocess
from dataclasses import replace
from datetime import datetime, timezone

import psycopg
import pytest
from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

from artio_orchestra_cli.app import main as cli_main
from artio_orchestra_core import (
    Dataset,
    Ed25519BundleSigner,
    Ed25519BundleVerifier,
    SignedBundleError,
    canonical_bundle,
)
from artio_orchestra_core.signed_bundle import (
    encode,
    public_key_fingerprint,
    public_key_pem,
    verify_file,
)
from artio_orchestra_master.dataset_registry import PostgresDatasetRegistry
from artio_orchestra_master.evidence_archive import (
    EvidenceSegmentExporter,
    PostgresEvidenceArchiveLedger,
    reconstruct_project,
)
from artio_orchestra_master.evidence_store import PostgresEvidenceStore
from artio_orchestra_master.governance import EVIDENCE_KEY, GovernanceBundleImporter
from artio_orchestra_master.postgres_migrations import COMPONENT_SCHEMAS
from tests.unit.test_evidence_segment_archive import AT, PREFIX, MemoryWormSink, _seed
from tests.unit.test_governance_importer import NOW, bundle, governed_outcome

OLD_KEY = Ed25519PrivateKey.generate()
NEW_KEY = Ed25519PrivateKey.generate()


def _signed_outcome(document, key=OLD_KEY, key_id="finance-agent", run_id="agent-run-1"):
    outcome = replace(governed_outcome(document), run_id=run_id)
    attributes = {EVIDENCE_KEY: {
        "schema_version": "1.0.0",
        "bundle": document,
        "attestation": Ed25519BundleSigner(key_id, key).sign(document),
    }}
    return replace(outcome, envelope=replace(
        outcome.envelope, extra_attributes=json.dumps(attributes).encode("utf-8")))


def _importer(dsn, key=OLD_KEY, key_id="finance-agent"):
    datasets = PostgresDatasetRegistry(dsn)
    datasets.register(Dataset(
        dataset_id="finance.daily-ledger", tenant_id="xogta", project_id="finance",
        name="Daily ledger", owner_id="finance-owner", steward_id="finance-steward",
        created_at=NOW, updated_at=NOW,
    ))
    evidence = PostgresEvidenceStore(dsn)
    return evidence, GovernanceBundleImporter(datasets, evidence, verifier=Ed25519BundleVerifier(
        {key_id: key.public_key()}, {"finance-agent": key_id}))


def _exported(dsn, document=None):
    evidence, importer = _importer(dsn)
    assert importer.import_outcome(_signed_outcome(document or bundle()))
    [record] = evidence.signed_bundles("finance", "agent-run-1")
    return encode(record)


def _altered(data, change):
    document = json.loads(data)
    change(document)
    return json.dumps(document).encode()


def test_accepted_bundle_keeps_the_exact_signed_bytes_and_its_key(postgres_dsn) -> None:
    document = bundle()
    # Text, numbers and an escaped NUL that a jsonb column would not keep.
    document["producer_note"] = {"text": "Zürich \U0001f43b \x00", "ratio": 1e-07, "whole": 1.0}
    evidence, importer = _importer(postgres_dsn)
    outcome = _signed_outcome(document)

    assert importer.import_outcome(outcome)
    assert importer.import_outcome(outcome)  # redelivered

    [record] = evidence.signed_bundles("finance", "agent-run-1")
    assert evidence.signed_bundles("finance", "native-1") == [record]
    assert record.signed_payload.encode("ascii") == canonical_bundle(document)
    assert record.bundle_sha256 == hashlib.sha256(canonical_bundle(document)).hexdigest()
    assert (record.algorithm, record.key_id, record.agent_id) == ("Ed25519", "finance-agent", "finance-agent")
    assert record.key_fingerprint == public_key_fingerprint(OLD_KEY.public_key())
    assert verify_file(encode(record), key_fingerprint=record.key_fingerprint) == record


def test_a_refused_bundle_leaves_no_signature(postgres_dsn) -> None:
    evidence, importer = _importer(postgres_dsn)
    document = bundle()
    document["artifacts"][0]["tenant_id"] = "other"
    with pytest.raises(ValueError, match="tenant does not match"):
        importer.import_outcome(_signed_outcome(document))
    assert evidence.signed_bundles("finance", "agent-run-1") == []


def test_cli_round_trip_from_store_to_offline_verification(
    postgres_dsn, tmp_path, monkeypatch, capsys
) -> None:
    _exported(postgres_dsn)
    key, other = tmp_path / "agent.pem", tmp_path / "other.pem"
    key.write_text(public_key_pem(OLD_KEY.public_key()))
    other.write_text(public_key_pem(NEW_KEY.public_key()))
    file = tmp_path / "run.signed-bundle.json"
    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN", postgres_dsn)
    export = ["--allow-env-secrets", "signed-bundle", "export", "--project-id", "finance"]
    assert cli_main(export + ["--run-id", "agent-run-1", "--output", str(file)]) == 0
    capsys.readouterr()

    # Offline: neither a DSN nor the ability to connect to one.
    monkeypatch.delenv("ARTIO_ORCHESTRA_POSTGRES_DSN", raising=False)
    monkeypatch.setattr(psycopg, "connect", lambda *a, **k: pytest.fail("verify opened a database"))
    verify = ["signed-bundle", "verify", str(file)]
    assert cli_main(verify + ["--public-key", str(key), "--json"]) == 0
    report = json.loads(capsys.readouterr().out)
    assert report["verified"] and report["signed"]["native_run_id"] == "native-1"
    assert report["not_signed"]["run_id"] == "agent-run-1"
    assert cli_main(verify + ["--key-fingerprint", report["key_fingerprint"]]) == 0
    assert "signature verified" in capsys.readouterr().out

    assert cli_main(verify + ["--public-key", str(other)]) == 1
    assert "not the trusted key" in capsys.readouterr().err
    assert cli_main(verify + ["--key-fingerprint", public_key_fingerprint(NEW_KEY.public_key())]) == 1
    capsys.readouterr()
    # The key inside the file is never enough.
    with pytest.raises(SystemExit) as refused:
        cli_main(verify)
    assert refused.value.code == 2
    assert "--public-key" in capsys.readouterr().err


def test_a_forged_file_with_its_own_key_fails_against_the_signers_key(postgres_dsn) -> None:
    genuine = _exported(postgres_dsn)
    document = json.loads(genuine)
    payload = document["signed_payload"].replace("SUCCEEDED", "SUCCEEDEX")
    document["signed_payload"] = payload
    document["bundle_sha256"] = hashlib.sha256(payload.encode()).hexdigest()
    forged = Ed25519BundleSigner("finance-agent", NEW_KEY).sign(json.loads(payload))
    document["attestation"]["signature"] = forged["signature"]
    document["public_key"] = {
        "pem": public_key_pem(NEW_KEY.public_key()),
        "fingerprint": public_key_fingerprint(NEW_KEY.public_key()),
    }
    data = json.dumps(document).encode()

    with pytest.raises(SignedBundleError, match="not the trusted key"):
        verify_file(data, public_key=public_key_pem(OLD_KEY.public_key()).encode())
    # Claiming the genuine key's fingerprint does not help either.
    document["public_key"]["fingerprint"] = public_key_fingerprint(OLD_KEY.public_key())
    with pytest.raises(SignedBundleError, match="does not match its fingerprint"):
        verify_file(json.dumps(document).encode(),
                    key_fingerprint=public_key_fingerprint(OLD_KEY.public_key()))


@pytest.mark.parametrize(("change", "message"), (
    (lambda d: d.update(signed_payload=d["signed_payload"].replace("SUCCEEDED", "FAILED")), "SHA-256"),
    (lambda d: (
        d.update(signed_payload=d["signed_payload"].replace("SUCCEEDED", "FAILED")),
        d.update(bundle_sha256=hashlib.sha256(d["signed_payload"].encode()).hexdigest()),
    ), "does not verify"),
    (lambda d: d["attestation"].pop("signature"), "no signature"),
    (lambda d: d["attestation"].update(signature=""), "no signature"),
    (lambda d: d.pop("attestation"), "no signature"),
    (lambda d: d["attestation"].update(signature="AAAA"), "does not verify"),
    (lambda d: d["attestation"].update(algorithm="none"), "unsupported signature algorithm"),
    (lambda d: d["recorded"].update(project_id="marketing"), "project_id is not the signed bundle's"),
    (lambda d: d["recorded"].update(correlation_id="another"), "correlation_id is not the signed"),
    (lambda d: d.update(format="artio-orchestra-signed-bundle-v2"), "not a artio-orchestra"),
    (lambda d: d.update(note="extra"), "fields"),
))
def test_an_altered_file_fails(postgres_dsn, change, message) -> None:
    data = _altered(_exported(postgres_dsn), change)
    with pytest.raises(SignedBundleError, match=message):
        verify_file(data, key_fingerprint=public_key_fingerprint(OLD_KEY.public_key()))


def test_verification_requires_a_key_from_outside_the_file(postgres_dsn) -> None:
    data = _exported(postgres_dsn)
    with pytest.raises(SignedBundleError, match="obtained separately"):
        verify_file(data)


def test_bundles_signed_before_a_key_rotation_still_verify(postgres_dsn) -> None:
    evidence, before = _importer(postgres_dsn)
    assert before.import_outcome(_signed_outcome(bundle()))

    # The old key is gone from the Master's configuration.
    after = GovernanceBundleImporter(
        PostgresDatasetRegistry(postgres_dsn), evidence,
        verifier=Ed25519BundleVerifier(
            {"finance-agent-2": NEW_KEY.public_key()}, {"finance-agent": "finance-agent-2"}),
    )
    with pytest.raises(ValueError, match="key does not match"):
        after.import_outcome(_signed_outcome(bundle(), run_id="agent-run-2"))
    assert after.import_outcome(
        _signed_outcome(bundle(), NEW_KEY, "finance-agent-2", run_id="agent-run-2"))

    [old] = evidence.signed_bundles("finance", "agent-run-1")
    [new] = evidence.signed_bundles("finance", "agent-run-2")
    assert verify_file(encode(old), public_key=public_key_pem(OLD_KEY.public_key()).encode()) == old
    assert verify_file(encode(new), public_key=public_key_pem(NEW_KEY.public_key()).encode()) == new
    with pytest.raises(SignedBundleError):
        verify_file(encode(old), public_key=public_key_pem(NEW_KEY.public_key()).encode())


def test_export_asks_which_bundle_when_a_run_has_several(postgres_dsn, monkeypatch, capsys) -> None:
    evidence, importer = _importer(postgres_dsn)
    second = bundle()
    second["note"] = "second attempt"
    importer.import_outcome(_signed_outcome(bundle()))
    importer.import_outcome(_signed_outcome(second))
    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN", postgres_dsn)
    export = ["--allow-env-secrets", "signed-bundle", "export", "--project-id", "finance",
              "--run-id", "agent-run-1"]
    assert cli_main(export) == 1
    message = capsys.readouterr().err
    digest = hashlib.sha256(canonical_bundle(second)).hexdigest()
    assert "2 signed bundles" in message and digest in message
    assert cli_main(export + ["--bundle-sha256", digest]) == 0
    assert json.loads(capsys.readouterr().out)["bundle_sha256"] == digest


def test_export_refuses_a_row_altered_in_the_database(postgres_dsn, monkeypatch, capsys) -> None:
    _exported(postgres_dsn)
    with psycopg.connect(postgres_dsn) as connection:
        connection.execute(
            "UPDATE governance_signed_bundles SET "
            "signed_payload = replace(signed_payload, 'SUCCEEDED', 'FAILED')")
    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN", postgres_dsn)
    assert cli_main(["--allow-env-secrets", "signed-bundle", "export", "--project-id", "finance",
                     "--run-id", "agent-run-1"]) == 1
    assert "SHA-256" in capsys.readouterr().err


def _downgrade_to_v165(dsn):
    """The governance schema as v1.6.5 created it: its own statements."""
    with psycopg.connect(dsn) as connection:
        connection.execute(
            "CREATE TABLE artio_orchestra_schema_versions (component TEXT PRIMARY KEY, "
            "version INTEGER NOT NULL, updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP)")
        for statement in COMPONENT_SCHEMAS["governance-evidence"]:
            if "governance_signed_bundles" not in statement:
                connection.execute(statement)
        connection.execute(
            "INSERT INTO artio_orchestra_schema_versions VALUES ('governance-evidence', 2)")


def test_v165_evidence_and_archive_survive_the_upgrade(
    postgres_dsn, tmp_path, monkeypatch, capsys
) -> None:
    _downgrade_to_v165(postgres_dsn)
    with psycopg.connect(postgres_dsn) as connection:
        # Rows and an archive from before the table existed.
        for statement, parameters in _seed_statements(postgres_dsn):
            connection.execute(statement, parameters)
    evidence = PostgresEvidenceStore(postgres_dsn)  # upgrades
    ledger, sink = PostgresEvidenceArchiveLedger(postgres_dsn), MemoryWormSink()
    exporter = EvidenceSegmentExporter(evidence, ledger, sink, PREFIX)
    exporter.export("finance", AT)
    before = dict(sink.objects)
    assert exporter.verify("finance", AT).current

    monkeypatch.setenv("ARTIO_ORCHESTRA_POSTGRES_DSN", postgres_dsn)
    export = ["--allow-env-secrets", "signed-bundle", "export", "--project-id", "finance"]
    assert cli_main(export + ["--run-id", "run-1"]) == 1
    assert "signature not recorded" in capsys.readouterr().err
    assert cli_main(export + ["--run-id", "no-such-run"]) == 1
    assert "has no evidence" in capsys.readouterr().err

    # New evidence extends the old archive; its segments are untouched.
    _, importer = _importer(postgres_dsn)
    importer.import_outcome(_signed_outcome(bundle()))
    exporter.export("finance", AT)
    assert exporter.verify("finance", AT).current
    assert {uri: sink.objects[uri] for uri in before} == before
    [archived] = [
        entry["record"] for entry in reconstruct_project("finance", ledger.segments("finance"), sink.get)
        if entry["kind"] == "signed_bundle"
    ]
    [record] = evidence.signed_bundles("finance", "agent-run-1")
    assert type(record).from_record(archived) == record


def _seed_statements(dsn):
    collected = []

    class Collector:
        def execute(self, statement, parameters):
            collected.append((statement, parameters))

    # _seed migrates first; hand it a connection so only the rows are taken.
    import tests.unit.test_evidence_segment_archive as archive_tests

    migrate, archive_tests.migrate_postgres_component = (
        archive_tests.migrate_postgres_component, lambda *a: None)
    try:
        _seed(dsn, "finance", 1, 3, connection=Collector())
    finally:
        archive_tests.migrate_postgres_component = migrate
    return collected


def test_archive_verify_checks_each_archived_signature(postgres_dsn) -> None:
    _exported(postgres_dsn)
    with psycopg.connect(postgres_dsn) as connection:  # altered before it was archived
        connection.execute("UPDATE governance_signed_bundles SET signature = 'AAAA'")
    exporter = EvidenceSegmentExporter(
        PostgresEvidenceStore(postgres_dsn), PostgresEvidenceArchiveLedger(postgres_dsn),
        MemoryWormSink(), PREFIX)
    exporter.export("finance", AT)
    result = exporter.verify("finance", AT)
    assert not result.ok and "does not verify" in result.error


def test_large_records_end_a_segment_early(postgres_dsn, monkeypatch) -> None:
    import artio_orchestra_master.evidence_archive as archive

    _seed(postgres_dsn, "finance", 1, 10)
    monkeypatch.setattr(archive, "SEGMENT_MAXIMUM_BYTES", 1000)
    evidence, sink = PostgresEvidenceStore(postgres_dsn), MemoryWormSink()
    exporter = EvidenceSegmentExporter(
        evidence, PostgresEvidenceArchiveLedger(postgres_dsn), sink, PREFIX)
    report = exporter.export("finance", AT)
    assert report.records_written == 30 and report.segments_written > 5
    assert exporter.verify("finance", AT).current


@pytest.mark.skipif(shutil.which("openssl") is None, reason="openssl is not installed")
def test_an_auditor_can_verify_with_openssl_alone(postgres_dsn, tmp_path) -> None:
    from base64 import b64decode

    document = json.loads(_exported(postgres_dsn))
    (tmp_path / "bundle.json").write_text(document["signed_payload"], encoding="ascii")
    (tmp_path / "bundle.sig").write_bytes(b64decode(document["attestation"]["signature"]))
    (tmp_path / "agent.pem").write_text(public_key_pem(OLD_KEY.public_key()))
    der = subprocess.run(["openssl", "pkey", "-pubin", "-in", "agent.pem", "-outform", "DER"],
                         cwd=tmp_path, check=True, capture_output=True).stdout
    assert document["public_key"]["fingerprint"] == "sha256:" + hashlib.sha256(der).hexdigest()
    checked = subprocess.run(
        ["openssl", "pkeyutl", "-verify", "-pubin", "-inkey", "agent.pem", "-rawin",
         "-in", "bundle.json", "-sigfile", "bundle.sig"],
        cwd=tmp_path, capture_output=True, text=True)
    if "rawin" in checked.stderr or "not supported" in checked.stderr:
        pytest.skip("this openssl has no Ed25519 one-shot verification")
    assert checked.returncode == 0, checked.stderr


def test_recorded_at_is_an_aware_timestamp(postgres_dsn) -> None:
    recorded = json.loads(_exported(postgres_dsn))["recorded"]["recorded_at"]
    assert datetime.fromisoformat(recorded).tzinfo == timezone.utc
